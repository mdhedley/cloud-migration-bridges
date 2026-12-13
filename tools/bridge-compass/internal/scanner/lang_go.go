package scanner

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
)

// hasImportPathSegments reports whether pattern appears as a contiguous sequence
// of whole slash-delimited path segments inside impPath.
func hasImportPathSegments(impPath, pattern string) bool {
	impSegs := strings.Split(strings.Trim(impPath, "/"), "/")
	patSegs := strings.Split(strings.Trim(pattern, "/"), "/")
	if len(patSegs) == 0 || len(patSegs) > len(impSegs) {
		return false
	}
	for i := 0; i <= len(impSegs)-len(patSegs); i++ {
		match := true
		for j := range patSegs {
			if impSegs[i+j] != patSegs[j] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func hasAWSServiceImport(impPath, svc string) bool {
	return hasImportPathSegments(impPath, "aws-sdk-go-v2/service/"+svc) ||
		hasImportPathSegments(impPath, "aws-sdk-go/service/"+svc)
}

func goImportTarget(impPath string) (serviceTarget, bool) {
	switch {
	case hasImportPathSegments(impPath, "go.mongodb.org/mongo-driver"):
		return targetNativeMongo, true
	case hasAWSServiceImport(impPath, "dynamodb"),
		hasAWSServiceImport(impPath, "dynamodbstreams"),
		hasImportPathSegments(impPath, "aws-sdk-go-v2/feature/dynamodb/attributevalue"):
		return targetDynamoDB, true
	case hasAWSServiceImport(impPath, "sqs"), hasAWSServiceImport(impPath, "sns"):
		return targetSQSSNS, true
	case hasAWSServiceImport(impPath, "s3"),
		hasImportPathSegments(impPath, "aws-sdk-go-v2/feature/s3/manager"):
		return targetS3, true
	case hasAWSServiceImport(impPath, "eventbridge"):
		return targetEventBridge, true
	case hasAWSServiceImport(impPath, "kinesis"):
		return targetKinesis, true
	case hasAWSServiceImport(impPath, "secretsmanager"),
		hasAWSServiceImport(impPath, "ssm"),
		hasAWSServiceImport(impPath, "kms"):
		return targetSecretsKMS, true
	case hasImportPathSegments(impPath, "github.com/aws/aws-lambda-go"):
		return targetServerless, true
	case hasImportPathSegments(impPath, "azure-sdk-for-go/sdk/storage/azblob"):
		return targetAzureBlob, true
	case hasImportPathSegments(impPath, "azure-sdk-for-go/sdk/data/azcosmos"),
		hasImportPathSegments(impPath, "azure-sdk-for-go/sdk/data/aztables"):
		return targetCosmos, true
	case hasImportPathSegments(impPath, "azure-sdk-for-go/sdk/messaging/azservicebus"),
		hasImportPathSegments(impPath, "azure-sdk-for-go/sdk/storage/azqueue"):
		return targetServiceBus, true
	case hasImportPathSegments(impPath, "azure-sdk-for-go/sdk/messaging/azeventgrid"),
		hasImportPathSegments(impPath, "azure-sdk-for-go/sdk/messaging/eventgrid/aznamespaces"):
		return targetEventGrid, true
	case hasImportPathSegments(impPath, "azure-sdk-for-go/sdk/messaging/azeventhubs"):
		return targetEventHubs, true
	case hasImportPathSegments(impPath, "azure-sdk-for-go/sdk/security/keyvault"),
		hasImportPathSegments(impPath, "azure-sdk-for-go/sdk/data/azappconfig"):
		return targetSecretsKMS, true
	case hasAWSServiceImport(impPath, "bedrockruntime"),
		hasImportPathSegments(impPath, "azure-sdk-for-go/sdk/ai/azopenai"),
		hasImportPathSegments(impPath, "github.com/openai/openai-go"):
		return targetGenAI, true
	case hasAWSServiceImport(impPath, "sfn"):
		return targetWorkflows, true
	case hasAWSServiceImport(impPath, "cognitoidentityprovider"),
		hasImportPathSegments(impPath, "github.com/AzureAD/microsoft-authentication-library-for-go"):
		return targetIdentity, true
	default:
		return serviceTarget{}, false
	}
}

type goTypeKind int

const (
	goTypeNone goTypeKind = iota
	goTypeSDK
	goTypeStruct
)

type goTypeInfo struct {
	kind       goTypeKind
	target     serviceTarget
	structName string
}

type goScope struct {
	parent    *goScope
	vars      map[string]goTypeInfo
	selectors map[string]goTypeInfo
}

func newGoScope(parent *goScope) *goScope {
	return &goScope{
		parent:    parent,
		vars:      make(map[string]goTypeInfo),
		selectors: make(map[string]goTypeInfo),
	}
}

func (s *goScope) defineVar(name string, ty goTypeInfo) {
	if name == "" || name == "_" {
		return
	}
	s.vars[name] = ty
}

func (s *goScope) assignVar(name string, ty goTypeInfo) {
	if name == "" || name == "_" {
		return
	}
	for cur := s; cur != nil; cur = cur.parent {
		if _, exists := cur.vars[name]; exists {
			cur.vars[name] = ty
			return
		}
	}
	s.vars[name] = ty
}

func (s *goScope) lookupVar(name string) (goTypeInfo, bool) {
	for cur := s; cur != nil; cur = cur.parent {
		if ty, exists := cur.vars[name]; exists {
			return ty, true
		}
	}
	return goTypeInfo{}, false
}

func (s *goScope) setSelector(path string, ty goTypeInfo) {
	if path == "" {
		return
	}
	s.selectors[path] = ty
}

func (s *goScope) lookupSelector(path string) (goTypeInfo, bool) {
	for cur := s; cur != nil; cur = cur.parent {
		if ty, exists := cur.selectors[path]; exists {
			return ty, true
		}
	}
	return goTypeInfo{}, false
}

type goASTScanner struct {
	sf             SourceFile
	fset           *token.FileSet
	engine         *ruleEngine
	pkgTargets     map[string]serviceTarget
	structFields   map[string]map[string]goTypeInfo
	structEmbedded map[string]serviceTarget
	typeAliases    map[string]goTypeInfo
	funcReturns    map[string][]goTypeInfo
	methodReturns  map[string]map[string][]goTypeInfo
	findings       []Finding
}

func scanGoFile(sf SourceFile, engine *ruleEngine) []Finding {
	fset := token.NewFileSet()
	fileAST, err := parser.ParseFile(fset, sf.RelPath, sf.Content, parser.ParseComments)
	if err != nil {
		// Fall back to text scanner on syntactically incomplete Go snippets.
		return scanTextFile(sf, engine)
	}

	sc := &goASTScanner{
		sf:             sf,
		fset:           fset,
		engine:         engine,
		pkgTargets:     make(map[string]serviceTarget),
		structFields:   make(map[string]map[string]goTypeInfo),
		structEmbedded: make(map[string]serviceTarget),
		typeAliases:    make(map[string]goTypeInfo),
		funcReturns:    make(map[string][]goTypeInfo),
		methodReturns:  make(map[string]map[string][]goTypeInfo),
	}

	for _, imp := range fileAST.Imports {
		path := strings.Trim(imp.Path.Value, `"`)
		t, ok := goImportTarget(path)
		if !ok {
			continue
		}
		alias := path[strings.LastIndex(path, "/")+1:]
		if imp.Name != nil && imp.Name.Name != "" && imp.Name.Name != "_" && imp.Name.Name != "." {
			alias = imp.Name.Name
		}
		// Do not register /types subpackages as callable client packages; they only define model types.
		if !strings.HasSuffix(path, "/types") && (imp.Name == nil || (imp.Name.Name != "_" && imp.Name.Name != ".")) {
			sc.pkgTargets[alias] = t
		}

		pos := fset.Position(imp.Pos())
		verdict := VerdictPassStage1
		reason := "Detected Stage 1 compatible Go SDK import: " + path
		rec := "Deploy " + t.TerraformModule + " in sidecar_spec topology."
		if t.BridgeID == "native-gcp" {
			verdict = VerdictPassNativeGCP
			reason = "Detected MongoDB Go driver import: " + path
			rec = "Firestore with MongoDB compatibility (Category 0 — no wire bridge needed)."
		}
		sc.findings = append(sc.findings, Finding{
			File:            sf.RelPath,
			Line:            pos.Line,
			Column:          pos.Column,
			Language:        "go",
			BridgeID:        t.BridgeID,
			BridgeSlug:      t.BridgeSlug,
			TerraformModule: t.TerraformModule,
			Symbol:          path,
			Verdict:         verdict,
			Reason:          reason,
			Recommendation:  rec,
		})
	}

	// Pass 1: collect struct names, type aliases, and struct field types.
	sc.collectDecls(fileAST)

	// Pass 2: collect package-level variable bindings and walk function/method bodies with lexical scopes.
	rootScope := newGoScope(nil)
	for _, decl := range fileAST.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.VAR {
			continue
		}
		for _, spec := range gd.Specs {
			if vs, ok := spec.(*ast.ValueSpec); ok {
				sc.bindValueSpec(vs, rootScope)
			}
		}
	}

	for _, decl := range fileAST.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		fnScope := newGoScope(rootScope)
		sc.bindFieldList(fn.Recv, fnScope)
		if fn.Type != nil {
			sc.bindFieldList(fn.Type.Params, fnScope)
			sc.bindFieldList(fn.Type.Results, fnScope)
		}
		sc.walkBlockBody(fn.Body, fnScope)
	}

	return sc.findings
}

func (sc *goASTScanner) collectDecls(fileAST *ast.File) {
	// First register all top-level struct names so self/cross-referencing struct fields resolve cleanly.
	for _, decl := range fileAST.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.TYPE {
			continue
		}
		for _, spec := range gd.Specs {
			ts, ok := spec.(*ast.TypeSpec)
			if !ok {
				continue
			}
			if _, isStruct := ts.Type.(*ast.StructType); isStruct {
				if _, exists := sc.structFields[ts.Name.Name]; !exists {
					sc.structFields[ts.Name.Name] = make(map[string]goTypeInfo)
				}
			}
		}
	}

	// Register type aliases and struct field definitions.
	for _, decl := range fileAST.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.TYPE {
			continue
		}
		for _, spec := range gd.Specs {
			ts, ok := spec.(*ast.TypeSpec)
			if !ok {
				continue
			}
			if st, isStruct := ts.Type.(*ast.StructType); isStruct {
				sc.collectStructFields(ts.Name.Name, st)
			} else if ty := sc.resolveTypeExpr(ts.Type); ty.kind != goTypeNone {
				sc.typeAliases[ts.Name.Name] = ty
			}
		}
	}

	// Register function and method return types (including multi-value returns).
	for _, decl := range fileAST.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Type == nil || fn.Type.Results == nil || len(fn.Type.Results.List) == 0 {
			continue
		}
		retTypes := sc.resolveFieldListTypes(fn.Type.Results)
		if len(retTypes) == 0 {
			continue
		}
		if fn.Recv == nil || len(fn.Recv.List) == 0 {
			sc.funcReturns[fn.Name.Name] = retTypes
			continue
		}
		recvTy := sc.resolveTypeExpr(fn.Recv.List[0].Type)
		if recvTy.kind == goTypeStruct {
			if sc.methodReturns[recvTy.structName] == nil {
				sc.methodReturns[recvTy.structName] = make(map[string][]goTypeInfo)
			}
			sc.methodReturns[recvTy.structName][fn.Name.Name] = retTypes
		}
	}
}

func (sc *goASTScanner) resolveFieldListTypes(fl *ast.FieldList) []goTypeInfo {
	if fl == nil {
		return nil
	}
	var out []goTypeInfo
	for _, f := range fl.List {
		ty := sc.resolveTypeExpr(f.Type)
		if len(f.Names) == 0 {
			out = append(out, ty)
			continue
		}
		for range f.Names {
			out = append(out, ty)
		}
	}
	return out
}

func (sc *goASTScanner) collectStructFields(structName string, st *ast.StructType) {
	if st == nil || st.Fields == nil {
		return
	}
	fields := sc.structFields[structName]
	if fields == nil {
		fields = make(map[string]goTypeInfo)
		sc.structFields[structName] = fields
	}
	for _, f := range st.Fields.List {
		ty := sc.resolveTypeExpr(f.Type)
		if len(f.Names) == 0 {
			// Embedded field (e.g., *dynamodb.Client or *Inner).
			embName := embeddedFieldName(f.Type)
			if embName != "" && ty.kind != goTypeNone {
				fields[embName] = ty
			}
			if ty.kind == goTypeSDK {
				sc.structEmbedded[structName] = ty.target
			}
			continue
		}
		for _, name := range f.Names {
			fields[name.Name] = ty
		}
	}
}

func embeddedFieldName(expr ast.Expr) string {
	for {
		if star, ok := expr.(*ast.StarExpr); ok {
			expr = star.X
			continue
		}
		break
	}
	switch e := expr.(type) {
	case *ast.Ident:
		return e.Name
	case *ast.SelectorExpr:
		return e.Sel.Name
	default:
		return ""
	}
}

func (sc *goASTScanner) resolveTypeExpr(expr ast.Expr) goTypeInfo {
	for {
		switch e := expr.(type) {
		case *ast.StarExpr:
			expr = e.X
			continue
		case *ast.ParenExpr:
			expr = e.X
			continue
		}
		break
	}

	switch e := expr.(type) {
	case *ast.SelectorExpr:
		if id, ok := e.X.(*ast.Ident); ok {
			if t, found := sc.pkgTargets[id.Name]; found {
				return goTypeInfo{kind: goTypeSDK, target: t}
			}
		}
	case *ast.Ident:
		if _, isStruct := sc.structFields[e.Name]; isStruct {
			return goTypeInfo{kind: goTypeStruct, structName: e.Name}
		}
		if alias, ok := sc.typeAliases[e.Name]; ok {
			return alias
		}
	}
	return goTypeInfo{kind: goTypeNone}
}

func (sc *goASTScanner) bindFieldList(fl *ast.FieldList, scope *goScope) {
	if fl == nil {
		return
	}
	for _, f := range fl.List {
		ty := sc.resolveTypeExpr(f.Type)
		for _, name := range f.Names {
			scope.defineVar(name.Name, ty)
		}
	}
}

func (sc *goASTScanner) bindValueSpec(vs *ast.ValueSpec, scope *goScope) {
	for _, val := range vs.Values {
		sc.walkExpr(val, scope)
	}
	if vs.Type != nil {
		ty := sc.resolveTypeExpr(vs.Type)
		for _, name := range vs.Names {
			scope.defineVar(name.Name, ty)
		}
		return
	}
	if len(vs.Values) == len(vs.Names) {
		for i, name := range vs.Names {
			ty := sc.resolveExprType(vs.Values[i], scope)
			scope.defineVar(name.Name, ty)
		}
		return
	}
	if len(vs.Values) == 1 && len(vs.Names) >= 1 {
		rets := sc.resolveExprMultiTypes(vs.Values[0], scope)
		for i, name := range vs.Names {
			ty := goTypeInfo{kind: goTypeNone}
			if i < len(rets) {
				ty = rets[i]
			}
			scope.defineVar(name.Name, ty)
		}
		return
	}
	for _, name := range vs.Names {
		scope.defineVar(name.Name, goTypeInfo{kind: goTypeNone})
	}
}

func (sc *goASTScanner) walkBlock(blk *ast.BlockStmt, parent *goScope) {
	if blk == nil {
		return
	}
	sc.walkBlockBody(blk, newGoScope(parent))
}

func (sc *goASTScanner) walkBlockBody(blk *ast.BlockStmt, scope *goScope) {
	if blk == nil {
		return
	}
	for _, stmt := range blk.List {
		sc.walkStmt(stmt, scope)
	}
}

func (sc *goASTScanner) walkStmt(stmt ast.Stmt, scope *goScope) {
	if stmt == nil {
		return
	}
	switch s := stmt.(type) {
	case *ast.BlockStmt:
		sc.walkBlock(s, scope)
	case *ast.DeclStmt:
		gd, ok := s.Decl.(*ast.GenDecl)
		if !ok {
			return
		}
		switch gd.Tok {
		case token.VAR:
			for _, spec := range gd.Specs {
				if vs, ok := spec.(*ast.ValueSpec); ok {
					sc.bindValueSpec(vs, scope)
				}
			}
		case token.TYPE:
			for _, spec := range gd.Specs {
				if ts, ok := spec.(*ast.TypeSpec); ok {
					if st, isStruct := ts.Type.(*ast.StructType); isStruct {
						sc.collectStructFields(ts.Name.Name, st)
					} else if ty := sc.resolveTypeExpr(ts.Type); ty.kind != goTypeNone {
						sc.typeAliases[ts.Name.Name] = ty
					}
				}
			}
		}
	case *ast.AssignStmt:
		// Walk RHS expressions first so calls in RHS resolve against current bindings before LHS shadows them.
		for _, rhs := range s.Rhs {
			sc.walkExpr(rhs, scope)
		}
		resolved := make([]goTypeInfo, len(s.Lhs))
		if len(s.Lhs) == len(s.Rhs) {
			for i := range s.Rhs {
				resolved[i] = sc.resolveExprType(s.Rhs[i], scope)
			}
		} else if len(s.Rhs) == 1 && len(s.Lhs) >= 1 {
			rets := sc.resolveExprMultiTypes(s.Rhs[0], scope)
			for i := 0; i < len(resolved) && i < len(rets); i++ {
				resolved[i] = rets[i]
			}
		}
		for i, lhs := range s.Lhs {
			ty := resolved[i]
			switch target := lhs.(type) {
			case *ast.Ident:
				if s.Tok == token.DEFINE {
					scope.defineVar(target.Name, ty)
				} else {
					scope.assignVar(target.Name, ty)
				}
			case *ast.SelectorExpr:
				sc.walkExpr(target.X, scope)
				if chain := selectorChainKey(target); chain != "" {
					scope.setSelector(chain, ty)
				}
			default:
				sc.walkExpr(lhs, scope)
			}
		}
	case *ast.ExprStmt:
		sc.walkExpr(s.X, scope)
	case *ast.ReturnStmt:
		for _, r := range s.Results {
			sc.walkExpr(r, scope)
		}
	case *ast.GoStmt:
		sc.walkExpr(s.Call, scope)
	case *ast.DeferStmt:
		sc.walkExpr(s.Call, scope)
	case *ast.SendStmt:
		sc.walkExpr(s.Chan, scope)
		sc.walkExpr(s.Value, scope)
	case *ast.IncDecStmt:
		sc.walkExpr(s.X, scope)
	case *ast.LabeledStmt:
		sc.walkStmt(s.Stmt, scope)
	case *ast.IfStmt:
		ifScope := newGoScope(scope)
		sc.walkStmt(s.Init, ifScope)
		sc.walkExpr(s.Cond, ifScope)
		sc.walkBlock(s.Body, ifScope)
		sc.walkStmt(s.Else, ifScope)
	case *ast.ForStmt:
		forScope := newGoScope(scope)
		sc.walkStmt(s.Init, forScope)
		sc.walkExpr(s.Cond, forScope)
		sc.walkStmt(s.Post, forScope)
		sc.walkBlock(s.Body, forScope)
	case *ast.RangeStmt:
		rangeScope := newGoScope(scope)
		sc.walkExpr(s.X, rangeScope)
		if id, ok := s.Key.(*ast.Ident); ok {
			if s.Tok == token.DEFINE {
				rangeScope.defineVar(id.Name, goTypeInfo{kind: goTypeNone})
			} else {
				rangeScope.assignVar(id.Name, goTypeInfo{kind: goTypeNone})
			}
		}
		if id, ok := s.Value.(*ast.Ident); ok {
			if s.Tok == token.DEFINE {
				rangeScope.defineVar(id.Name, goTypeInfo{kind: goTypeNone})
			} else {
				rangeScope.assignVar(id.Name, goTypeInfo{kind: goTypeNone})
			}
		}
		sc.walkBlock(s.Body, rangeScope)
	case *ast.SwitchStmt:
		swScope := newGoScope(scope)
		sc.walkStmt(s.Init, swScope)
		sc.walkExpr(s.Tag, swScope)
		if s.Body != nil {
			for _, st := range s.Body.List {
				cc, ok := st.(*ast.CaseClause)
				if !ok {
					continue
				}
				caseScope := newGoScope(swScope)
				for _, e := range cc.List {
					sc.walkExpr(e, caseScope)
				}
				for _, bodyStmt := range cc.Body {
					sc.walkStmt(bodyStmt, caseScope)
				}
			}
		}
	case *ast.TypeSwitchStmt:
		swScope := newGoScope(scope)
		sc.walkStmt(s.Init, swScope)
		var switchVar string
		switch a := s.Assign.(type) {
		case *ast.AssignStmt:
			if len(a.Lhs) == 1 {
				if id, ok := a.Lhs[0].(*ast.Ident); ok {
					switchVar = id.Name
				}
			}
			for _, r := range a.Rhs {
				sc.walkExpr(r, swScope)
			}
		case *ast.ExprStmt:
			sc.walkExpr(a.X, swScope)
		}
		if s.Body != nil {
			for _, st := range s.Body.List {
				cc, ok := st.(*ast.CaseClause)
				if !ok {
					continue
				}
				caseScope := newGoScope(swScope)
				if switchVar != "" {
					ty := goTypeInfo{kind: goTypeNone}
					if len(cc.List) == 1 {
						ty = sc.resolveTypeExpr(cc.List[0])
					}
					caseScope.defineVar(switchVar, ty)
				}
				for _, bodyStmt := range cc.Body {
					sc.walkStmt(bodyStmt, caseScope)
				}
			}
		}
	case *ast.SelectStmt:
		if s.Body != nil {
			for _, st := range s.Body.List {
				cc, ok := st.(*ast.CommClause)
				if !ok {
					continue
				}
				commScope := newGoScope(scope)
				sc.walkStmt(cc.Comm, commScope)
				for _, bodyStmt := range cc.Body {
					sc.walkStmt(bodyStmt, commScope)
				}
			}
		}
	}
}

func (sc *goASTScanner) walkExpr(expr ast.Expr, scope *goScope) {
	if expr == nil {
		return
	}
	switch e := expr.(type) {
	case *ast.CallExpr:
		for _, arg := range e.Args {
			sc.walkExpr(arg, scope)
		}
		if sel, ok := e.Fun.(*ast.SelectorExpr); ok {
			sc.walkExpr(sel.X, scope)
			sc.inspectSelectorCall(e, sel, scope)
		} else {
			sc.walkExpr(e.Fun, scope)
		}
	case *ast.FuncLit:
		fnScope := newGoScope(scope)
		if e.Type != nil {
			sc.bindFieldList(e.Type.Params, fnScope)
			sc.bindFieldList(e.Type.Results, fnScope)
		}
		sc.walkBlockBody(e.Body, fnScope)
	case *ast.SelectorExpr:
		sc.walkExpr(e.X, scope)
	case *ast.BinaryExpr:
		sc.walkExpr(e.X, scope)
		sc.walkExpr(e.Y, scope)
	case *ast.UnaryExpr:
		sc.walkExpr(e.X, scope)
	case *ast.ParenExpr:
		sc.walkExpr(e.X, scope)
	case *ast.StarExpr:
		sc.walkExpr(e.X, scope)
	case *ast.CompositeLit:
		for _, elt := range e.Elts {
			sc.walkExpr(elt, scope)
		}
	case *ast.KeyValueExpr:
		sc.walkExpr(e.Key, scope)
		sc.walkExpr(e.Value, scope)
	case *ast.IndexExpr:
		sc.walkExpr(e.X, scope)
		sc.walkExpr(e.Index, scope)
	case *ast.IndexListExpr:
		sc.walkExpr(e.X, scope)
		for _, idx := range e.Indices {
			sc.walkExpr(idx, scope)
		}
	case *ast.SliceExpr:
		sc.walkExpr(e.X, scope)
		sc.walkExpr(e.Low, scope)
		sc.walkExpr(e.High, scope)
		sc.walkExpr(e.Max, scope)
	case *ast.TypeAssertExpr:
		sc.walkExpr(e.X, scope)
	}
}

func (sc *goASTScanner) resolveExprType(expr ast.Expr, scope *goScope) goTypeInfo {
	if expr == nil {
		return goTypeInfo{kind: goTypeNone}
	}
	switch e := expr.(type) {
	case *ast.ParenExpr:
		return sc.resolveExprType(e.X, scope)
	case *ast.UnaryExpr:
		return sc.resolveExprType(e.X, scope)
	case *ast.StarExpr:
		return sc.resolveExprType(e.X, scope)
	case *ast.Ident:
		if ty, exists := scope.lookupVar(e.Name); exists {
			return ty
		}
		return goTypeInfo{kind: goTypeNone}
	case *ast.SelectorExpr:
		if chain := selectorChainKey(e); chain != "" {
			if ty, exists := scope.lookupSelector(chain); exists {
				return ty
			}
		}
		base := sc.resolveExprType(e.X, scope)
		if base.kind == goTypeStruct {
			if fields, ok := sc.structFields[base.structName]; ok {
				if fty, exists := fields[e.Sel.Name]; exists {
					return fty
				}
			}
		}
		return goTypeInfo{kind: goTypeNone}
	case *ast.CompositeLit:
		return sc.resolveTypeExpr(e.Type)
	case *ast.TypeAssertExpr:
		return sc.resolveTypeExpr(e.Type)
	case *ast.CallExpr:
		return sc.resolveCallReturnType(e, scope)
	default:
		return goTypeInfo{kind: goTypeNone}
	}
}

func (sc *goASTScanner) resolveExprMultiTypes(expr ast.Expr, scope *goScope) []goTypeInfo {
	if call, ok := expr.(*ast.CallExpr); ok {
		if rets := sc.resolveCallReturnTypes(call, scope); len(rets) > 0 {
			return rets
		}
	}
	return []goTypeInfo{sc.resolveExprType(expr, scope)}
}

func (sc *goASTScanner) resolveCallReturnTypes(call *ast.CallExpr, scope *goScope) []goTypeInfo {
	switch fn := call.Fun.(type) {
	case *ast.Ident:
		if rets, ok := sc.funcReturns[fn.Name]; ok && len(rets) > 0 {
			return rets
		}
	case *ast.SelectorExpr:
		// Package constructor call: e.g. dynamodb.NewFromConfig(cfg), azblob.NewClient(...)
		if pkgID, ok := fn.X.(*ast.Ident); ok {
			if _, shadowed := scope.lookupVar(pkgID.Name); !shadowed {
				if t, isPkg := sc.pkgTargets[pkgID.Name]; isPkg {
					return []goTypeInfo{{kind: goTypeSDK, target: t}}
				}
			}
		}
		recvTy := sc.resolveExprType(fn.X, scope)
		if recvTy.kind == goTypeStruct {
			if methods, ok := sc.methodReturns[recvTy.structName]; ok {
				if rets, exists := methods[fn.Sel.Name]; exists && len(rets) > 0 {
					return rets
				}
			}
		}
		// Sub-client constructors on SDK clients: e.g. cosmosClient.NewContainer(...), sbClient.NewSender(...)
		if recvTy.kind == goTypeSDK && strings.HasPrefix(fn.Sel.Name, "New") {
			return []goTypeInfo{recvTy}
		}
	}
	return nil
}

func (sc *goASTScanner) resolveCallReturnType(call *ast.CallExpr, scope *goScope) goTypeInfo {
	if rets := sc.resolveCallReturnTypes(call, scope); len(rets) > 0 {
		return rets[0]
	}
	return goTypeInfo{kind: goTypeNone}
}

func (sc *goASTScanner) inspectSelectorCall(call *ast.CallExpr, sel *ast.SelectorExpr, scope *goScope) {
	op := sel.Sel.Name
	var target serviceTarget
	var isPkgRecv bool

	if recvID, ok := sel.X.(*ast.Ident); ok {
		if ty, exists := scope.lookupVar(recvID.Name); exists {
			switch ty.kind {
			case goTypeSDK:
				target = ty.target
			case goTypeStruct:
				if emb, hasEmb := sc.structEmbedded[ty.structName]; hasEmb {
					target = emb
				}
			default:
				// Explicitly shadowed non-SDK variable: do NOT fall back to pkgTargets.
				return
			}
		} else if pkgTarget, isPkg := sc.pkgTargets[recvID.Name]; isPkg {
			target = pkgTarget
			isPkgRecv = true
		}
	} else {
		recvTy := sc.resolveExprType(sel.X, scope)
		switch recvTy.kind {
		case goTypeSDK:
			target = recvTy.target
		case goTypeStruct:
			if emb, hasEmb := sc.structEmbedded[recvTy.structName]; hasEmb {
				target = emb
			}
		}
	}

	if target.BridgeID == "" || target.BridgeID == "native-gcp" {
		return
	}
	// Skip client/sub-client constructors and functional option builders.
	if strings.HasPrefix(op, "New") || (isPkgRecv && strings.HasPrefix(op, "With")) {
		return
	}

	pos := sc.fset.Position(call.Pos())
	callText := nodeSourceText(sc.fset, sc.sf.Content, call)
	if callText == "" {
		callText = op
	}
	verdict, canonicalOp, reason, rec := sc.engine.classifyOperation(target, op, callText)

	recvLabel := formatGoReceiver(sel.X)
	symbol := op
	if recvLabel != "" {
		symbol = recvLabel + "." + op
	}

	sc.findings = append(sc.findings, Finding{
		File:            sc.sf.RelPath,
		Line:            pos.Line,
		Column:          pos.Column,
		Language:        "go",
		BridgeID:        target.BridgeID,
		BridgeSlug:      target.BridgeSlug,
		TerraformModule: target.TerraformModule,
		Symbol:          symbol,
		Operation:       canonicalOp,
		Verdict:         verdict,
		Reason:          reason,
		Recommendation:  rec,
	})
}

func selectorChainKey(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.Ident:
		return e.Name
	case *ast.SelectorExpr:
		base := selectorChainKey(e.X)
		if base == "" {
			return ""
		}
		return base + "." + e.Sel.Name
	case *ast.ParenExpr:
		return selectorChainKey(e.X)
	default:
		return ""
	}
}

func formatGoReceiver(expr ast.Expr) string {
	if chain := selectorChainKey(expr); chain != "" {
		return chain
	}
	if call, ok := expr.(*ast.CallExpr); ok {
		if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
			if base := formatGoReceiver(sel.X); base != "" {
				return base + "." + sel.Sel.Name + "()"
			}
		}
		if id, ok := call.Fun.(*ast.Ident); ok {
			return id.Name + "()"
		}
	}
	return ""
}

func nodeSourceText(fset *token.FileSet, content []byte, n ast.Node) string {
	if n == nil || !n.Pos().IsValid() || !n.End().IsValid() {
		return ""
	}
	tf := fset.File(n.Pos())
	if tf == nil {
		return ""
	}
	start := tf.Offset(n.Pos())
	end := tf.Offset(n.End())
	if start < 0 || end < start || end > len(content) {
		return ""
	}
	return string(content[start:end])
}
