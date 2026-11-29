package scanner

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
)

func goImportTarget(impPath string) (serviceTarget, bool) {
	switch {
	case strings.Contains(impPath, "go.mongodb.org/mongo-driver"):
		return targetNativeMongo, true
	case strings.Contains(impPath, "service/dynamodb"):
		return targetDynamoDB, true
	case strings.Contains(impPath, "service/sqs"), strings.Contains(impPath, "service/sns"):
		return targetSQSSNS, true
	case strings.Contains(impPath, "service/s3"):
		return targetS3, true
	case strings.Contains(impPath, "service/eventbridge"):
		return targetEventBridge, true
	case strings.Contains(impPath, "service/kinesis"):
		return targetKinesis, true
	case strings.Contains(impPath, "service/secretsmanager"), strings.Contains(impPath, "service/ssm"), strings.Contains(impPath, "service/kms"):
		return targetSecretsKMS, true
	case strings.Contains(impPath, "aws-lambda-go"):
		return targetServerless, true
	case strings.Contains(impPath, "storage/azblob"):
		return targetAzureBlob, true
	case strings.Contains(impPath, "data/azcosmos"), strings.Contains(impPath, "data/aztables"):
		return targetCosmos, true
	case strings.Contains(impPath, "messaging/azservicebus"):
		return targetServiceBus, true
	case strings.Contains(impPath, "messaging/azeventgrid"):
		return targetEventGrid, true
	case strings.Contains(impPath, "messaging/azeventhubs"):
		return targetEventHubs, true
	case strings.Contains(impPath, "security/keyvault"), strings.Contains(impPath, "azappconfig"):
		return targetSecretsKMS, true
	case strings.Contains(impPath, "service/bedrockruntime"), strings.Contains(impPath, "ai/azopenai"), strings.Contains(impPath, "github.com/openai/openai-go"):
		return targetGenAI, true
	case strings.Contains(impPath, "service/sfn"):
		return targetWorkflows, true
	case strings.Contains(impPath, "service/cognitoidentityprovider"), strings.Contains(impPath, "microsoft-authentication-library-for-go"):
		return targetIdentity, true
	default:
		return serviceTarget{}, false
	}
}

func scanGoFile(sf SourceFile, engine *ruleEngine) []Finding {
	fset := token.NewFileSet()
	fileAST, err := parser.ParseFile(fset, sf.RelPath, sf.Content, parser.ParseComments)
	if err != nil {
		// Fall back to text scanner on syntactically incomplete Go snippets.
		return scanTextFile(sf, engine)
	}

	var findings []Finding
	pkgTargets := make(map[string]serviceTarget)
	varTargets := make(map[string]serviceTarget)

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
		pkgTargets[alias] = t

		pos := fset.Position(imp.Pos())
		verdict := VerdictPassStage1
		reason := "Detected Stage 1 compatible Go SDK import: " + path
		rec := "Deploy " + t.TerraformModule + " in sidecar_spec topology."
		if t.BridgeID == "native-gcp" {
			verdict = VerdictPassNativeGCP
			reason = "Detected MongoDB Go driver import: " + path
			rec = "Firestore with MongoDB compatibility (Category 0 — no wire bridge needed)."
		}
		findings = append(findings, Finding{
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

	// Track parameter types like func f(c *s3.Client)
	ast.Inspect(fileAST, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.Field:
			if t, ok := resolveGoTypeTarget(node.Type, pkgTargets); ok {
				for _, name := range node.Names {
					varTargets[name.Name] = t
				}
			}
		case *ast.AssignStmt:
			if len(node.Lhs) == 1 && len(node.Rhs) == 1 {
				if id, ok := node.Lhs[0].(*ast.Ident); ok {
					if call, ok := node.Rhs[0].(*ast.CallExpr); ok {
						if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
							if pkgID, ok := sel.X.(*ast.Ident); ok {
								if t, ok := pkgTargets[pkgID.Name]; ok {
									varTargets[id.Name] = t
								}
							}
						}
					}
				}
			}
		case *ast.CallExpr:
			sel, ok := node.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			recv, ok := sel.X.(*ast.Ident)
			if !ok {
				return true
			}
			t, hasVar := varTargets[recv.Name]
			if !hasVar {
				t, hasVar = pkgTargets[recv.Name]
			}
			if !hasVar || t.BridgeID == "native-gcp" {
				return true
			}
			op := sel.Sel.Name
			if op == "NewFromConfig" || op == "New" || op == "NewClient" || op == "NewDefaultCredential" {
				return true
			}
			pos := fset.Position(node.Pos())
			verdict, canonicalOp, reason, rec := engine.classifyOperation(t, op, op)
			findings = append(findings, Finding{
				File:            sf.RelPath,
				Line:            pos.Line,
				Column:          pos.Column,
				Language:        "go",
				BridgeID:        t.BridgeID,
				BridgeSlug:      t.BridgeSlug,
				TerraformModule: t.TerraformModule,
				Symbol:          recv.Name + "." + op,
				Operation:       canonicalOp,
				Verdict:         verdict,
				Reason:          reason,
				Recommendation:  rec,
			})
		}
		return true
	})

	return findings
}

func resolveGoTypeTarget(expr ast.Expr, pkgTargets map[string]serviceTarget) (serviceTarget, bool) {
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = star.X
	}
	if sel, ok := expr.(*ast.SelectorExpr); ok {
		if id, ok := sel.X.(*ast.Ident); ok {
			t, found := pkgTargets[id.Name]
			return t, found
		}
	}
	return serviceTarget{}, false
}
