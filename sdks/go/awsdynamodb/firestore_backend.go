package awsdynamodb

import (
	"context"
	"fmt"
	"strings"

	"cloud.google.com/go/firestore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type firestoreBackend struct {
	fs *firestore.Client
}

func (b firestoreBackend) Get(ctx context.Context, collection, id string) (map[string]any, error) {
	snap, err := b.fs.Collection(collection).Doc(id).Get(ctx)
	if status.Code(err) == codes.NotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return snap.Data(), nil
}

func (b firestoreBackend) Set(ctx context.Context, collection, id string, fields map[string]any) error {
	_, err := b.fs.Collection(collection).Doc(id).Set(ctx, fields)
	return err
}

func (b firestoreBackend) Delete(ctx context.Context, collection, id string) error {
	_, err := b.fs.Collection(collection).Doc(id).Delete(ctx)
	return err
}

func (b firestoreBackend) RunTx(ctx context.Context, fn func(context.Context, TxBackend) error) error {
	return b.fs.RunTransaction(ctx, func(tctx context.Context, ftx *firestore.Transaction) error {
		return fn(tctx, firestoreTx{fs: b.fs, ftx: ftx})
	})
}

func (b firestoreBackend) ScanRange(ctx context.Context, collection string, kr coretypes.KeyRange, maxReadDocs int) (RangeScanResult, error) {
	if err := validateFirestoreKeyRange(kr); err != nil {
		return RangeScanResult{}, err
	}
	if b.fs == nil {
		return RangeScanResult{}, validationErr("FirestoreClient is not initialized")
	}
	fq := buildFirestoreRangeQuery(b.fs.Collection(collection), kr, maxReadDocs)
	snaps, err := fq.Documents(ctx).GetAll()
	if err != nil {
		if kr.Descending && status.Code(err) == codes.FailedPrecondition {
			return b.scanDescendingViaAsc(ctx, collection, kr, maxReadDocs)
		}
		return RangeScanResult{}, err
	}
	docs := make([]StoredDoc, 0, len(snaps))
	for _, snap := range snaps {
		docs = append(docs, StoredDoc{
			ID:     snap.Ref.ID,
			Fields: snap.Data(),
		})
	}
	hasMore := maxReadDocs > 0 && len(docs) >= maxReadDocs
	return RangeScanResult{Docs: docs, HasMore: hasMore}, nil
}

func (b firestoreBackend) scanDescendingViaAsc(ctx context.Context, collection string, kr coretypes.KeyRange, maxReadDocs int) (RangeScanResult, error) {
	ascKR := kr
	ascKR.Descending = false
	ascKR.Limit = 0
	if kr.StartAfter != "" {
		if ascKR.EndBefore == "" || kr.StartAfter < ascKR.EndBefore {
			ascKR.EndBefore = kr.StartAfter
		}
		ascKR.StartAfter = ""
	}
	res, err := b.ScanRange(ctx, collection, ascKR, 0)
	if err != nil {
		return RangeScanResult{}, err
	}
	for i, j := 0, len(res.Docs)-1; i < j; i, j = i+1, j-1 {
		res.Docs[i], res.Docs[j] = res.Docs[j], res.Docs[i]
	}
	if maxReadDocs > 0 && len(res.Docs) > maxReadDocs {
		res.Docs = res.Docs[:maxReadDocs]
		res.HasMore = true
	} else {
		res.HasMore = maxReadDocs > 0 && len(res.Docs) >= maxReadDocs
	}
	return res, nil
}

func validateFirestoreKeyRange(kr coretypes.KeyRange) error {
	for _, bound := range []struct {
		name string
		val  string
	}{
		{"PrefixID", kr.PrefixID},
		{"StartAt", kr.StartAt},
		{"AfterID", kr.AfterID},
		{"StartAfter", kr.StartAfter},
		{"EndAt", kr.EndAt},
		{"EndBefore", kr.EndBefore},
	} {
		if strings.Contains(bound.val, "/") {
			return validationErr(fmt.Sprintf("awsdynamodb: %s %q must not contain '/'", bound.name, bound.val))
		}
	}
	return nil
}

func buildFirestoreRangeQuery(col *firestore.CollectionRef, kr coretypes.KeyRange, maxReadDocs int) firestore.Query {
	dir := firestore.Asc
	if kr.Descending {
		dir = firestore.Desc
	}
	fq := col.OrderBy(firestore.DocumentID, dir)
	if kr.PrefixID != "" {
		fq = fq.Where(firestore.DocumentID, ">=", col.Doc(kr.PrefixID)).
			Where(firestore.DocumentID, "<", col.Doc(kr.PrefixID+"\uf8ff"))
	}
	if kr.StartAt != "" {
		fq = fq.Where(firestore.DocumentID, ">=", col.Doc(kr.StartAt))
	}
	if kr.AfterID != "" {
		fq = fq.Where(firestore.DocumentID, ">", col.Doc(kr.AfterID))
	}
	if kr.EndAt != "" {
		fq = fq.Where(firestore.DocumentID, "<=", col.Doc(kr.EndAt))
	}
	if kr.EndBefore != "" {
		fq = fq.Where(firestore.DocumentID, "<", col.Doc(kr.EndBefore))
	}
	if kr.StartAfter != "" {
		if kr.Descending {
			fq = fq.Where(firestore.DocumentID, "<", col.Doc(kr.StartAfter))
		} else {
			fq = fq.Where(firestore.DocumentID, ">", col.Doc(kr.StartAfter))
		}
	}
	if maxReadDocs > 0 {
		fq = fq.Limit(maxReadDocs)
	}
	return fq
}

type firestoreTx struct {
	fs  *firestore.Client
	ftx *firestore.Transaction
}

func (t firestoreTx) Get(_ context.Context, collection, id string) (map[string]any, error) {
	snap, err := t.ftx.Get(t.fs.Collection(collection).Doc(id))
	if status.Code(err) == codes.NotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return snap.Data(), nil
}

func (t firestoreTx) Set(_ context.Context, collection, id string, fields map[string]any) error {
	return t.ftx.Set(t.fs.Collection(collection).Doc(id), fields)
}

func (t firestoreTx) Delete(_ context.Context, collection, id string) error {
	return t.ftx.Delete(t.fs.Collection(collection).Doc(id))
}
