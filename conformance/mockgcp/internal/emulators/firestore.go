package emulators

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cloud.google.com/go/firestore/apiv1/firestorepb"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// FirestoreEmulator provides an in-memory stateful Cloud Firestore v1 gRPC + REST server.
type FirestoreEmulator struct {
	firestorepb.UnimplementedFirestoreServer

	mu    sync.RWMutex
	docs  map[string]*firestorepb.Document
	txs   map[string]map[string]*firestorepb.Document
	txSeq atomic.Uint64
}

// NewFirestoreEmulator creates a new stateful Firestore emulator.
func NewFirestoreEmulator() *FirestoreEmulator {
	return &FirestoreEmulator{
		docs: make(map[string]*firestorepb.Document),
		txs:  make(map[string]map[string]*firestorepb.Document),
	}
}

// Handler returns an HTTP/1.1 + h2c + gRPC handler serving both Firestore gRPC and REST v1.
func (f *FirestoreEmulator) Handler() http.Handler {
	grpcSrv := grpc.NewServer()
	firestorepb.RegisterFirestoreServer(grpcSrv, f)

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("/v1/", f.handleREST)

	root := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor == 2 && strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc") {
			grpcSrv.ServeHTTP(w, r)
			return
		}
		mux.ServeHTTP(w, r)
	})
	return h2c.NewHandler(root, &http2.Server{})
}

func (f *FirestoreEmulator) handleREST(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "Only GET is supported on REST endpoint")
		return
	}
	escaped := strings.TrimPrefix(r.URL.EscapedPath(), "/v1/")
	parts := strings.Split(escaped, "/")
	// Expected:
	// projects/{proj}/databases/{db}/documents/{coll}
	// projects/{proj}/databases/{db}/documents/{coll}/{docID...}
	if len(parts) < 6 || parts[0] != "projects" || parts[2] != "databases" || parts[4] != "documents" {
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Unknown Firestore REST path")
		return
	}
	proj, _ := url.PathUnescape(parts[1])
	db, _ := url.PathUnescape(parts[3])
	coll, _ := url.PathUnescape(parts[5])
	parent := fmt.Sprintf("projects/%s/databases/%s/documents", proj, db)

	if len(parts) == 6 {
		pageSize := int32(0)
		if ps := r.URL.Query().Get("pageSize"); ps != "" {
			if n, err := strconv.ParseInt(ps, 10, 32); err == nil && n > 0 {
				pageSize = int32(n)
			}
		}
		resp, err := f.ListDocuments(r.Context(), &firestorepb.ListDocumentsRequest{
			Parent:       parent,
			CollectionId: coll,
			PageSize:     pageSize,
			PageToken:    r.URL.Query().Get("pageToken"),
		})
		if err != nil {
			writeGRPCStatusAsHTTP(w, err)
			return
		}
		b, err := protojson.MarshalOptions{EmitUnpopulated: false}.Marshal(resp)
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, "INTERNAL", err.Error())
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(b)
		return
	}

	docSegs := make([]string, len(parts)-6)
	for i, seg := range parts[6:] {
		u, _ := url.PathUnescape(seg)
		docSegs[i] = u
	}
	docName := parent + "/" + coll + "/" + strings.Join(docSegs, "/")
	doc, err := f.GetDocument(r.Context(), &firestorepb.GetDocumentRequest{Name: docName})
	if err != nil {
		writeGRPCStatusAsHTTP(w, err)
		return
	}
	b, err := protojson.MarshalOptions{EmitUnpopulated: false}.Marshal(doc)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "INTERNAL", err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(b)
}

func (f *FirestoreEmulator) snapshotForTx(tx []byte) (map[string]*firestorepb.Document, bool) {
	if len(tx) == 0 {
		return f.docs, true
	}
	snap, ok := f.txs[string(tx)]
	return snap, ok
}

func (f *FirestoreEmulator) GetDocument(_ context.Context, req *firestorepb.GetDocumentRequest) (*firestorepb.Document, error) {
	if req == nil || strings.TrimSpace(req.Name) == "" {
		return nil, status.Error(codes.InvalidArgument, "document name is required")
	}
	f.mu.RLock()
	defer f.mu.RUnlock()

	src := f.docs
	if tx := req.GetTransaction(); len(tx) > 0 {
		s, ok := f.txs[string(tx)]
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "unknown transaction")
		}
		src = s
	}
	doc, ok := src[req.Name]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "document %q not found", req.Name)
	}
	return applyDocMask(cloneFSDoc(doc), req.Mask), nil
}

func (f *FirestoreEmulator) BatchGetDocuments(req *firestorepb.BatchGetDocumentsRequest, stream firestorepb.Firestore_BatchGetDocumentsServer) error {
	if req == nil {
		return status.Error(codes.InvalidArgument, "request is required")
	}
	now := timestamppb.Now()

	f.mu.RLock()
	src, ok := f.snapshotForTx(req.GetTransaction())
	if !ok {
		f.mu.RUnlock()
		return status.Error(codes.InvalidArgument, "unknown transaction")
	}
	responses := make([]*firestorepb.BatchGetDocumentsResponse, 0, len(req.Documents))
	for _, name := range req.Documents {
		if doc, exists := src[name]; exists {
			responses = append(responses, &firestorepb.BatchGetDocumentsResponse{
				Result:   &firestorepb.BatchGetDocumentsResponse_Found{Found: applyDocMask(cloneFSDoc(doc), req.Mask)},
				ReadTime: now,
			})
		} else {
			responses = append(responses, &firestorepb.BatchGetDocumentsResponse{
				Result:   &firestorepb.BatchGetDocumentsResponse_Missing{Missing: name},
				ReadTime: now,
			})
		}
	}
	f.mu.RUnlock()

	for _, r := range responses {
		if err := stream.Send(r); err != nil {
			return err
		}
	}
	return nil
}

func (f *FirestoreEmulator) CreateDocument(_ context.Context, req *firestorepb.CreateDocumentRequest) (*firestorepb.Document, error) {
	if req == nil || req.Document == nil {
		return nil, status.Error(codes.InvalidArgument, "document is required")
	}
	id := req.DocumentId
	if id == "" {
		id = randomDocID()
	}
	name := strings.TrimRight(req.Parent, "/") + "/" + strings.Trim(req.CollectionId, "/") + "/" + id

	f.mu.Lock()
	defer f.mu.Unlock()
	if _, exists := f.docs[name]; exists {
		return nil, status.Errorf(codes.AlreadyExists, "document %q already exists", name)
	}
	now := timestamppb.Now()
	doc := cloneFSDoc(req.Document)
	doc.Name = name
	doc.CreateTime = now
	doc.UpdateTime = now
	f.docs[name] = doc
	return applyDocMask(cloneFSDoc(doc), req.Mask), nil
}

func (f *FirestoreEmulator) UpdateDocument(_ context.Context, req *firestorepb.UpdateDocumentRequest) (*firestorepb.Document, error) {
	if req == nil || req.Document == nil || req.Document.Name == "" {
		return nil, status.Error(codes.InvalidArgument, "document with name is required")
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	existing, exists := f.docs[req.Document.Name]
	if err := checkPrecondition(req.CurrentDocument, existing, exists); err != nil {
		return nil, err
	}
	now := timestamppb.Now()
	updated := mergeUpdateDoc(existing, req.Document, req.UpdateMask, now)
	f.docs[req.Document.Name] = updated
	return applyDocMask(cloneFSDoc(updated), req.Mask), nil
}

func (f *FirestoreEmulator) DeleteDocument(_ context.Context, req *firestorepb.DeleteDocumentRequest) (*emptypb.Empty, error) {
	if req == nil || req.Name == "" {
		return nil, status.Error(codes.InvalidArgument, "document name is required")
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	existing, exists := f.docs[req.Name]
	if err := checkPrecondition(req.CurrentDocument, existing, exists); err != nil {
		return nil, err
	}
	delete(f.docs, req.Name)
	return &emptypb.Empty{}, nil
}

func (f *FirestoreEmulator) BeginTransaction(_ context.Context, _ *firestorepb.BeginTransactionRequest) (*firestorepb.BeginTransactionResponse, error) {
	seq := f.txSeq.Add(1)
	var raw [8]byte
	binary.BigEndian.PutUint64(raw[:], seq)

	f.mu.Lock()
	snap := make(map[string]*firestorepb.Document, len(f.docs))
	for k, v := range f.docs {
		snap[k] = cloneFSDoc(v)
	}
	f.txs[string(raw[:])] = snap
	f.mu.Unlock()

	return &firestorepb.BeginTransactionResponse{Transaction: raw[:]}, nil
}

func (f *FirestoreEmulator) Commit(_ context.Context, req *firestorepb.CommitRequest) (*firestorepb.CommitResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	if len(req.Transaction) > 0 {
		if _, ok := f.txs[string(req.Transaction)]; !ok {
			return nil, status.Error(codes.InvalidArgument, "unknown transaction")
		}
		delete(f.txs, string(req.Transaction))
	}

	now := timestamppb.Now()
	// Stage writes against working copy so all preconditions succeed or fail atomically.
	staged := make(map[string]*firestorepb.Document)
	deleted := make(map[string]bool)

	lookup := func(name string) (*firestorepb.Document, bool) {
		if deleted[name] {
			return nil, false
		}
		if d, ok := staged[name]; ok {
			return d, true
		}
		d, ok := f.docs[name]
		return d, ok
	}

	results := make([]*firestorepb.WriteResult, len(req.Writes))
	for i, w := range req.Writes {
		if w == nil {
			return nil, status.Error(codes.InvalidArgument, "write entry is nil")
		}
		switch op := w.Operation.(type) {
		case *firestorepb.Write_Update:
			if op.Update == nil || op.Update.Name == "" {
				return nil, status.Error(codes.InvalidArgument, "write update missing document name")
			}
			existing, exists := lookup(op.Update.Name)
			if err := checkPrecondition(w.CurrentDocument, existing, exists); err != nil {
				return nil, err
			}
			updated := mergeUpdateDoc(existing, op.Update, w.UpdateMask, now)
			applyFieldTransforms(updated, w.UpdateTransforms, now)
			delete(deleted, op.Update.Name)
			staged[op.Update.Name] = updated
			results[i] = &firestorepb.WriteResult{UpdateTime: now}

		case *firestorepb.Write_Delete:
			existing, exists := lookup(op.Delete)
			if err := checkPrecondition(w.CurrentDocument, existing, exists); err != nil {
				return nil, err
			}
			delete(staged, op.Delete)
			deleted[op.Delete] = true
			results[i] = &firestorepb.WriteResult{UpdateTime: now}

		case *firestorepb.Write_Transform:
			if op.Transform == nil || op.Transform.Document == "" {
				return nil, status.Error(codes.InvalidArgument, "write transform missing document")
			}
			existing, exists := lookup(op.Transform.Document)
			if err := checkPrecondition(w.CurrentDocument, existing, exists); err != nil {
				return nil, err
			}
			var target *firestorepb.Document
			if exists {
				target = cloneFSDoc(existing)
				target.UpdateTime = now
			} else {
				target = &firestorepb.Document{
					Name:       op.Transform.Document,
					Fields:     make(map[string]*firestorepb.Value),
					CreateTime: now,
					UpdateTime: now,
				}
			}
			applyFieldTransforms(target, op.Transform.FieldTransforms, now)
			delete(deleted, target.Name)
			staged[target.Name] = target
			results[i] = &firestorepb.WriteResult{UpdateTime: now}

		default:
			return nil, status.Error(codes.InvalidArgument, "unsupported write operation")
		}
	}

	for name := range deleted {
		delete(f.docs, name)
	}
	for name, doc := range staged {
		f.docs[name] = doc
	}

	return &firestorepb.CommitResponse{
		CommitTime:   now,
		WriteResults: results,
	}, nil
}

func (f *FirestoreEmulator) BatchWrite(_ context.Context, req *firestorepb.BatchWriteRequest) (*firestorepb.BatchWriteResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	resp := &firestorepb.BatchWriteResponse{
		WriteResults: make([]*firestorepb.WriteResult, len(req.Writes)),
		Status:       make([]*statuspb.Status, 0, len(req.Writes)),
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	now := timestamppb.Now()
	for i, w := range req.Writes {
		if w == nil {
			resp.WriteResults[i] = &firestorepb.WriteResult{}
			resp.Status = append(resp.Status, &statuspb.Status{Code: int32(codes.InvalidArgument), Message: "write entry is nil"})
			continue
		}
		switch op := w.Operation.(type) {
		case *firestorepb.Write_Update:
			if op.Update == nil || op.Update.Name == "" {
				resp.WriteResults[i] = &firestorepb.WriteResult{}
				resp.Status = append(resp.Status, &statuspb.Status{Code: int32(codes.InvalidArgument), Message: "write update missing document name"})
				continue
			}
			existing, exists := f.docs[op.Update.Name]
			if err := checkPrecondition(w.CurrentDocument, existing, exists); err != nil {
				st := status.Convert(err)
				resp.WriteResults[i] = &firestorepb.WriteResult{}
				resp.Status = append(resp.Status, st.Proto())
				continue
			}
			updated := mergeUpdateDoc(existing, op.Update, w.UpdateMask, now)
			applyFieldTransforms(updated, w.UpdateTransforms, now)
			f.docs[op.Update.Name] = updated
			resp.WriteResults[i] = &firestorepb.WriteResult{UpdateTime: now}
			resp.Status = append(resp.Status, &statuspb.Status{Code: int32(codes.OK)})
		case *firestorepb.Write_Delete:
			existing, exists := f.docs[op.Delete]
			if err := checkPrecondition(w.CurrentDocument, existing, exists); err != nil {
				st := status.Convert(err)
				resp.WriteResults[i] = &firestorepb.WriteResult{}
				resp.Status = append(resp.Status, st.Proto())
				continue
			}
			delete(f.docs, op.Delete)
			resp.WriteResults[i] = &firestorepb.WriteResult{UpdateTime: now}
			resp.Status = append(resp.Status, &statuspb.Status{Code: int32(codes.OK)})
		default:
			resp.WriteResults[i] = &firestorepb.WriteResult{}
			resp.Status = append(resp.Status, &statuspb.Status{Code: int32(codes.InvalidArgument), Message: "unsupported write"})
		}
	}
	return resp, nil
}

func (f *FirestoreEmulator) Rollback(_ context.Context, req *firestorepb.RollbackRequest) (*emptypb.Empty, error) {
	if req != nil && len(req.Transaction) > 0 {
		f.mu.Lock()
		delete(f.txs, string(req.Transaction))
		f.mu.Unlock()
	}
	return &emptypb.Empty{}, nil
}

func (f *FirestoreEmulator) ListDocuments(_ context.Context, req *firestorepb.ListDocumentsRequest) (*firestorepb.ListDocumentsResponse, error) {
	if req == nil || req.Parent == "" || req.CollectionId == "" {
		return nil, status.Error(codes.InvalidArgument, "parent and collection_id are required")
	}
	prefix := strings.TrimRight(req.Parent, "/") + "/" + strings.Trim(req.CollectionId, "/") + "/"

	f.mu.RLock()
	var matched []*firestorepb.Document
	for name, doc := range f.docs {
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		rest := strings.TrimPrefix(name, prefix)
		if rest == "" || strings.Contains(rest, "/") {
			continue
		}
		matched = append(matched, applyDocMask(cloneFSDoc(doc), req.Mask))
	}
	f.mu.RUnlock()

	sort.Slice(matched, func(i, j int) bool {
		return matched[i].Name < matched[j].Name
	})

	startIdx := 0
	if req.PageToken != "" {
		if idx, err := strconv.Atoi(req.PageToken); err == nil && idx >= 0 {
			if idx > len(matched) {
				startIdx = len(matched)
			} else {
				startIdx = idx
			}
		} else {
			startIdx = len(matched)
		}
	}
	matched = matched[startIdx:]
	nextToken := ""
	if req.PageSize > 0 && int(req.PageSize) < len(matched) {
		nextToken = strconv.Itoa(startIdx + int(req.PageSize))
		matched = matched[:req.PageSize]
	}

	return &firestorepb.ListDocumentsResponse{
		Documents:     matched,
		NextPageToken: nextToken,
	}, nil
}

func (f *FirestoreEmulator) ListCollectionIds(_ context.Context, req *firestorepb.ListCollectionIdsRequest) (*firestorepb.ListCollectionIdsResponse, error) {
	if req == nil || req.Parent == "" {
		return nil, status.Error(codes.InvalidArgument, "parent is required")
	}
	prefix := strings.TrimRight(req.Parent, "/") + "/"
	seen := make(map[string]struct{})

	f.mu.RLock()
	for name := range f.docs {
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		rest := strings.TrimPrefix(name, prefix)
		if idx := strings.IndexByte(rest, '/'); idx > 0 {
			seen[rest[:idx]] = struct{}{}
		}
	}
	f.mu.RUnlock()

	ids := make([]string, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return &firestorepb.ListCollectionIdsResponse{CollectionIds: ids}, nil
}

func (f *FirestoreEmulator) RunQuery(req *firestorepb.RunQueryRequest, stream firestorepb.Firestore_RunQueryServer) error {
	if req == nil {
		return status.Error(codes.InvalidArgument, "request is required")
	}
	sq := req.GetStructuredQuery()
	if sq == nil {
		return status.Error(codes.InvalidArgument, "structured_query is required")
	}
	if len(sq.From) == 0 {
		return status.Error(codes.InvalidArgument, "from collection is required")
	}
	for _, sel := range sq.From {
		if sel == nil || strings.TrimSpace(sel.CollectionId) == "" {
			return status.Error(codes.InvalidArgument, "from collection is required")
		}
	}
	for _, o := range sq.OrderBy {
		if o == nil || o.GetField() == nil || strings.TrimSpace(o.GetField().GetFieldPath()) == "" {
			return status.Error(codes.InvalidArgument, "order_by field_path is required")
		}
	}
	if sq.Select != nil {
		for _, fp := range sq.Select.Fields {
			if fp == nil || strings.TrimSpace(fp.FieldPath) == "" {
				return status.Error(codes.InvalidArgument, "select field_path is required")
			}
		}
	}
	coll := sq.From[0].CollectionId
	allDesc := sq.From[0].AllDescendants
	parentPrefix := strings.TrimRight(req.Parent, "/") + "/" + coll + "/"
	now := timestamppb.Now()

	f.mu.RLock()
	src, ok := f.snapshotForTx(req.GetTransaction())
	if !ok {
		f.mu.RUnlock()
		return status.Error(codes.InvalidArgument, "unknown transaction")
	}
	var candidates []*firestorepb.Document
	for name, doc := range src {
		if !strings.HasPrefix(name, parentPrefix) {
			continue
		}
		if !allDesc {
			rest := strings.TrimPrefix(name, parentPrefix)
			if rest == "" || strings.Contains(rest, "/") {
				continue
			}
		}
		if sq.Where == nil || evalFSFilter(doc, sq.Where) {
			candidates = append(candidates, cloneFSDoc(doc))
		}
	}
	f.mu.RUnlock()

	orders := sq.OrderBy
	if len(orders) == 0 {
		orders = []*firestorepb.StructuredQuery_Order{{
			Field:     &firestorepb.StructuredQuery_FieldReference{FieldPath: "__name__"},
			Direction: firestorepb.StructuredQuery_ASCENDING,
		}}
	} else {
		hasName := false
		for _, o := range orders {
			if o.GetField().GetFieldPath() == "__name__" {
				hasName = true
				break
			}
		}
		if !hasName {
			lastDir := orders[len(orders)-1].Direction
			if lastDir == firestorepb.StructuredQuery_DIRECTION_UNSPECIFIED {
				lastDir = firestorepb.StructuredQuery_ASCENDING
			}
			orders = append(append([]*firestorepb.StructuredQuery_Order(nil), orders...), &firestorepb.StructuredQuery_Order{
				Field:     &firestorepb.StructuredQuery_FieldReference{FieldPath: "__name__"},
				Direction: lastDir,
			})
		}
	}

	sort.Slice(candidates, func(i, j int) bool {
		return compareDocsByOrders(candidates[i], candidates[j], orders) < 0
	})

	filtered := candidates[:0]
	for _, doc := range candidates {
		if sq.StartAt != nil && !matchesCursor(doc, orders, sq.StartAt, parentPrefix, true) {
			continue
		}
		if sq.EndAt != nil && !matchesCursor(doc, orders, sq.EndAt, parentPrefix, false) {
			continue
		}
		filtered = append(filtered, doc)
	}

	if sq.Offset > 0 {
		if int(sq.Offset) >= len(filtered) {
			filtered = nil
		} else {
			filtered = filtered[sq.Offset:]
		}
	}
	if sq.Limit != nil && sq.Limit.Value >= 0 && int(sq.Limit.Value) < len(filtered) {
		filtered = filtered[:sq.Limit.Value]
	}

	if len(filtered) == 0 {
		return stream.Send(&firestorepb.RunQueryResponse{ReadTime: now})
	}
	var mask *firestorepb.DocumentMask
	if sq.Select != nil && len(sq.Select.Fields) > 0 {
		paths := make([]string, 0, len(sq.Select.Fields))
		for _, fp := range sq.Select.Fields {
			paths = append(paths, fp.FieldPath)
		}
		mask = &firestorepb.DocumentMask{FieldPaths: paths}
	}
	for _, doc := range filtered {
		if err := stream.Send(&firestorepb.RunQueryResponse{
			Document: applyDocMask(doc, mask),
			ReadTime: now,
		}); err != nil {
			return err
		}
	}
	return nil
}

func checkPrecondition(pre *firestorepb.Precondition, existing *firestorepb.Document, exists bool) error {
	if pre == nil {
		return nil
	}
	switch cond := pre.ConditionType.(type) {
	case *firestorepb.Precondition_Exists:
		if cond.Exists && !exists {
			return status.Error(codes.NotFound, "document does not exist")
		}
		if !cond.Exists && exists {
			return status.Error(codes.AlreadyExists, "document already exists")
		}
	case *firestorepb.Precondition_UpdateTime:
		if !exists {
			return status.Error(codes.FailedPrecondition, "document missing for update_time precondition")
		}
		if !existing.UpdateTime.AsTime().Equal(cond.UpdateTime.AsTime()) {
			return status.Error(codes.FailedPrecondition, "update_time precondition failed")
		}
	}
	return nil
}

func mergeUpdateDoc(existing, incoming *firestorepb.Document, mask *firestorepb.DocumentMask, now *timestamppb.Timestamp) *firestorepb.Document {
	var createTime *timestamppb.Timestamp
	if existing != nil && existing.CreateTime != nil {
		createTime = existing.CreateTime
	} else {
		createTime = now
	}
	if mask == nil || len(mask.FieldPaths) == 0 || existing == nil {
		out := cloneFSDoc(incoming)
		out.CreateTime = createTime
		out.UpdateTime = now
		if out.Fields == nil {
			out.Fields = make(map[string]*firestorepb.Value)
		}
		return out
	}
	out := cloneFSDoc(existing)
	if out.Fields == nil {
		out.Fields = make(map[string]*firestorepb.Value)
	}
	for _, fp := range mask.FieldPaths {
		if val, ok := getDocField(incoming, fp); ok {
			setDocField(out, fp, cloneFSValue(val))
		} else {
			deleteDocField(out, fp)
		}
	}
	out.CreateTime = createTime
	out.UpdateTime = now
	return out
}

func applyFieldTransforms(doc *firestorepb.Document, transforms []*firestorepb.DocumentTransform_FieldTransform, now *timestamppb.Timestamp) {
	for _, ft := range transforms {
		if ft == nil {
			continue
		}
		if sv, ok := ft.TransformType.(*firestorepb.DocumentTransform_FieldTransform_SetToServerValue); ok {
			if sv.SetToServerValue == firestorepb.DocumentTransform_FieldTransform_REQUEST_TIME {
				setDocField(doc, ft.FieldPath, &firestorepb.Value{
					ValueType: &firestorepb.Value_TimestampValue{TimestampValue: now},
				})
			}
		}
	}
}

func applyDocMask(doc *firestorepb.Document, mask *firestorepb.DocumentMask) *firestorepb.Document {
	if mask == nil || len(mask.FieldPaths) == 0 {
		return doc
	}
	masked := &firestorepb.Document{
		Name:       doc.Name,
		Fields:     make(map[string]*firestorepb.Value),
		CreateTime: doc.CreateTime,
		UpdateTime: doc.UpdateTime,
	}
	for _, fp := range mask.FieldPaths {
		if v, ok := getDocField(doc, fp); ok {
			setDocField(masked, fp, cloneFSValue(v))
		}
	}
	return masked
}

func getDocField(doc *firestorepb.Document, path string) (*firestorepb.Value, bool) {
	if doc == nil {
		return nil, false
	}
	if path == "__name__" {
		return &firestorepb.Value{ValueType: &firestorepb.Value_ReferenceValue{ReferenceValue: doc.Name}}, true
	}
	parts := strings.Split(path, ".")
	cur := doc.Fields
	for i, p := range parts {
		if cur == nil {
			return nil, false
		}
		val, ok := cur[p]
		if !ok {
			return nil, false
		}
		if i == len(parts)-1 {
			return val, true
		}
		mv := val.GetMapValue()
		if mv == nil {
			return nil, false
		}
		cur = mv.Fields
	}
	return nil, false
}

func setDocField(doc *firestorepb.Document, path string, val *firestorepb.Value) {
	if doc.Fields == nil {
		doc.Fields = make(map[string]*firestorepb.Value)
	}
	parts := strings.Split(path, ".")
	cur := doc.Fields
	for i, p := range parts {
		if i == len(parts)-1 {
			cur[p] = val
			return
		}
		next, ok := cur[p]
		if !ok || next.GetMapValue() == nil {
			next = &firestorepb.Value{ValueType: &firestorepb.Value_MapValue{MapValue: &firestorepb.MapValue{Fields: make(map[string]*firestorepb.Value)}}}
			cur[p] = next
		} else if next.GetMapValue().Fields == nil {
			next.GetMapValue().Fields = make(map[string]*firestorepb.Value)
		}
		cur = next.GetMapValue().Fields
	}
}

func deleteDocField(doc *firestorepb.Document, path string) {
	if doc == nil || doc.Fields == nil {
		return
	}
	parts := strings.Split(path, ".")
	cur := doc.Fields
	for i, p := range parts {
		if i == len(parts)-1 {
			delete(cur, p)
			return
		}
		next, ok := cur[p]
		if !ok || next.GetMapValue() == nil {
			return
		}
		cur = next.GetMapValue().Fields
	}
}

func evalFSFilter(doc *firestorepb.Document, f *firestorepb.StructuredQuery_Filter) bool {
	if f == nil {
		return true
	}
	switch ft := f.FilterType.(type) {
	case *firestorepb.StructuredQuery_Filter_CompositeFilter:
		cf := ft.CompositeFilter
		if cf == nil || len(cf.Filters) == 0 {
			return true
		}
		if cf.Op == firestorepb.StructuredQuery_CompositeFilter_OR {
			for _, sub := range cf.Filters {
				if evalFSFilter(doc, sub) {
					return true
				}
			}
			return false
		}
		for _, sub := range cf.Filters {
			if !evalFSFilter(doc, sub) {
				return false
			}
		}
		return true

	case *firestorepb.StructuredQuery_Filter_FieldFilter:
		ff := ft.FieldFilter
		if ff == nil || ff.Field == nil {
			return true
		}
		val, ok := getDocField(doc, ff.Field.FieldPath)
		if !ok {
			return false
		}
		switch ff.Op {
		case firestorepb.StructuredQuery_FieldFilter_EQUAL:
			return compareFSValues(val, ff.Value) == 0
		case firestorepb.StructuredQuery_FieldFilter_NOT_EQUAL:
			return compareFSValues(val, ff.Value) != 0
		case firestorepb.StructuredQuery_FieldFilter_LESS_THAN:
			return compareFSValues(val, ff.Value) < 0
		case firestorepb.StructuredQuery_FieldFilter_LESS_THAN_OR_EQUAL:
			return compareFSValues(val, ff.Value) <= 0
		case firestorepb.StructuredQuery_FieldFilter_GREATER_THAN:
			return compareFSValues(val, ff.Value) > 0
		case firestorepb.StructuredQuery_FieldFilter_GREATER_THAN_OR_EQUAL:
			return compareFSValues(val, ff.Value) >= 0
		case firestorepb.StructuredQuery_FieldFilter_IN:
			arr := ff.Value.GetArrayValue()
			if arr == nil {
				return false
			}
			for _, cand := range arr.Values {
				if compareFSValues(val, cand) == 0 {
					return true
				}
			}
			return false
		case firestorepb.StructuredQuery_FieldFilter_NOT_IN:
			arr := ff.Value.GetArrayValue()
			if arr == nil {
				return true
			}
			for _, cand := range arr.Values {
				if compareFSValues(val, cand) == 0 {
					return false
				}
			}
			return true
		case firestorepb.StructuredQuery_FieldFilter_ARRAY_CONTAINS:
			arr := val.GetArrayValue()
			if arr == nil {
				return false
			}
			for _, elem := range arr.Values {
				if compareFSValues(elem, ff.Value) == 0 {
					return true
				}
			}
			return false
		}
		return false

	case *firestorepb.StructuredQuery_Filter_UnaryFilter:
		uf := ft.UnaryFilter
		if uf == nil || uf.GetField() == nil {
			return true
		}
		val, ok := getDocField(doc, uf.GetField().FieldPath)
		switch uf.Op {
		case firestorepb.StructuredQuery_UnaryFilter_IS_NULL:
			return ok && val.GetValueType() != nil && isNullVal(val)
		case firestorepb.StructuredQuery_UnaryFilter_IS_NOT_NULL:
			return ok && !isNullVal(val)
		}
	}
	return true
}

func isNullVal(v *firestorepb.Value) bool {
	_, ok := v.GetValueType().(*firestorepb.Value_NullValue)
	return ok
}

func compareDocsByOrders(a, b *firestorepb.Document, orders []*firestorepb.StructuredQuery_Order) int {
	for _, o := range orders {
		if o == nil {
			continue
		}
		fp := o.GetField().GetFieldPath()
		va, oka := getDocField(a, fp)
		vb, okb := getDocField(b, fp)
		var cmp int
		switch {
		case !oka && !okb:
			cmp = 0
		case !oka:
			cmp = -1
		case !okb:
			cmp = 1
		default:
			cmp = compareFSValues(va, vb)
		}
		if cmp != 0 {
			if o.Direction == firestorepb.StructuredQuery_DESCENDING {
				return -cmp
			}
			return cmp
		}
	}
	return 0
}

func matchesCursor(doc *firestorepb.Document, orders []*firestorepb.StructuredQuery_Order, cur *firestorepb.Cursor, parentPrefix string, isStart bool) bool {
	if cur == nil || len(cur.Values) == 0 {
		return true
	}
	n := len(cur.Values)
	if n > len(orders) {
		n = len(orders)
	}
	cmp := 0
	for i := 0; i < n; i++ {
		if orders[i] == nil || cur.Values[i] == nil {
			continue
		}
		fp := orders[i].GetField().GetFieldPath()
		docVal, ok := getDocField(doc, fp)
		if !ok {
			return false
		}
		cVal := cur.Values[i]
		if fp == "__name__" && cVal.GetReferenceValue() == "" && cVal.GetStringValue() != "" {
			s := cVal.GetStringValue()
			if !strings.HasPrefix(s, "projects/") {
				s = parentPrefix + s
			}
			cVal = &firestorepb.Value{ValueType: &firestorepb.Value_ReferenceValue{ReferenceValue: s}}
		}
		c := compareFSValues(docVal, cVal)
		if c != 0 {
			if orders[i].Direction == firestorepb.StructuredQuery_DESCENDING {
				cmp = -c
			} else {
				cmp = c
			}
			break
		}
	}
	if isStart {
		if cur.Before {
			return cmp >= 0
		}
		return cmp > 0
	}
	if cur.Before {
		return cmp < 0
	}
	return cmp <= 0
}

func compareFSValues(a, b *firestorepb.Value) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return -1
	}
	if b == nil {
		return 1
	}
	ta, tb := valueTypeRank(a), valueTypeRank(b)
	if ta != tb {
		if ta < tb {
			return -1
		}
		return 1
	}
	switch va := a.ValueType.(type) {
	case *firestorepb.Value_NullValue:
		return 0
	case *firestorepb.Value_BooleanValue:
		vb := b.GetBooleanValue()
		if va.BooleanValue == vb {
			return 0
		}
		if !va.BooleanValue && vb {
			return -1
		}
		return 1
	case *firestorepb.Value_IntegerValue:
		fa := float64(va.IntegerValue)
		var fb float64
		if bi, ok := b.ValueType.(*firestorepb.Value_IntegerValue); ok {
			if va.IntegerValue < bi.IntegerValue {
				return -1
			}
			if va.IntegerValue > bi.IntegerValue {
				return 1
			}
			return 0
		}
		fb = b.GetDoubleValue()
		if fa < fb {
			return -1
		}
		if fa > fb {
			return 1
		}
		return 0
	case *firestorepb.Value_DoubleValue:
		var fb float64
		if bi, ok := b.ValueType.(*firestorepb.Value_IntegerValue); ok {
			fb = float64(bi.IntegerValue)
		} else {
			fb = b.GetDoubleValue()
		}
		if va.DoubleValue < fb {
			return -1
		}
		if va.DoubleValue > fb {
			return 1
		}
		return 0
	case *firestorepb.Value_TimestampValue:
		ta := va.TimestampValue.AsTime()
		tb := b.GetTimestampValue().AsTime()
		if ta.Before(tb) {
			return -1
		}
		if ta.After(tb) {
			return 1
		}
		return 0
	case *firestorepb.Value_StringValue:
		return strings.Compare(va.StringValue, b.GetStringValue())
	case *firestorepb.Value_ReferenceValue:
		return strings.Compare(va.ReferenceValue, b.GetReferenceValue())
	case *firestorepb.Value_BytesValue:
		return strings.Compare(string(va.BytesValue), string(b.GetBytesValue()))
	default:
		return strings.Compare(a.String(), b.String())
	}
}

func valueTypeRank(v *firestorepb.Value) int {
	switch v.ValueType.(type) {
	case *firestorepb.Value_NullValue:
		return 0
	case *firestorepb.Value_BooleanValue:
		return 1
	case *firestorepb.Value_IntegerValue, *firestorepb.Value_DoubleValue:
		return 2
	case *firestorepb.Value_TimestampValue:
		return 3
	case *firestorepb.Value_StringValue:
		return 4
	case *firestorepb.Value_BytesValue:
		return 5
	case *firestorepb.Value_ReferenceValue:
		return 6
	case *firestorepb.Value_GeoPointValue:
		return 7
	case *firestorepb.Value_ArrayValue:
		return 8
	case *firestorepb.Value_MapValue:
		return 9
	default:
		return 10
	}
}

func cloneFSDoc(d *firestorepb.Document) *firestorepb.Document {
	if d == nil {
		return nil
	}
	return proto.Clone(d).(*firestorepb.Document)
}

func cloneFSValue(v *firestorepb.Value) *firestorepb.Value {
	if v == nil {
		return nil
	}
	return proto.Clone(v).(*firestorepb.Value)
}

func randomDocID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return base64.RawURLEncoding.EncodeToString(b[:])
}

func writeJSONError(w http.ResponseWriter, code int, statusStr, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{
			"code":    code,
			"message": msg,
			"status":  statusStr,
		},
	})
}

func writeGRPCStatusAsHTTP(w http.ResponseWriter, err error) {
	st := status.Convert(err)
	httpCode := http.StatusInternalServerError
	switch st.Code() {
	case codes.InvalidArgument:
		httpCode = http.StatusBadRequest
	case codes.NotFound:
		httpCode = http.StatusNotFound
	case codes.AlreadyExists:
		httpCode = http.StatusConflict
	case codes.FailedPrecondition:
		httpCode = http.StatusPreconditionFailed
	}
	writeJSONError(w, httpCode, st.Code().String(), st.Message())
}

// Unused import guard for time if needed.
var _ = time.UTC
