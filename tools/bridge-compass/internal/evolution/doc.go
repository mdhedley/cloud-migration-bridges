// Package evolution builds deterministic Stage 1 -> Stage 2 -> Stage 3
// migration evolution plans and Stage 3 cutover graduation rankings from
// static scan results, compatibility manifests, and optional Prometheus
// graduation metrics.
//
// Key components:
//   - Plan, PlanStep, Category0Graduation, ServiceGraduationScore, and Options
//   - ValidateTargetStage, Build, and BuildWithOptions for generating plans
//   - LoadGraduationMetrics, ParseGraduationPrometheus, and Render
package evolution
