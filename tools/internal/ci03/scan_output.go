package ci03

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

type catalogShardFile struct {
	name string
	body []byte
}

func buildCatalogShards(rows []map[string]any, stem string) ([]catalogShardFile, []map[string]any, error) {
	const shardLimit = 200
	files := make([]catalogShardFile, 0)
	shards := make([]map[string]any, 0)
	for i := 0; i < len(rows); i += shardLimit {
		end := min(i+shardLimit, len(rows))
		shardRows := rows[i:end]
		shardName := fmt.Sprintf("%s.workloads-%04d.json", stem, i/shardLimit+1)
		payload, err := json.MarshalIndent(shardRows, "", "  ")
		if err != nil {
			return nil, nil, err
		}
		payload = append(payload, '\n')
		files = append(files, catalogShardFile{name: shardName, body: payload})
		sum := sha256.Sum256(payload)
		shards = append(shards, map[string]any{
			"path":           shardName,
			"workload_count": len(shardRows),
			"sha256":         hex.EncodeToString(sum[:]),
		})
	}
	return files, shards, nil
}

func removeStaleCatalogShards(dir, stem string, keep map[string]struct{}) error {
	stale, _ := filepath.Glob(filepath.Join(dir, stem+".workloads-*.json"))
	for _, path := range stale {
		if _, ok := keep[filepath.Base(path)]; ok {
			continue
		}
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

// WriteShardedCatalog writes the sharded workload catalog manifest and shard JSON files.
func WriteShardedCatalog(catalog map[string]any, outputPath string) error {
	rows, _ := catalog["workloads"].([]map[string]any)
	dir := filepath.Dir(outputPath)
	stem := strings.TrimSuffix(filepath.Base(outputPath), filepath.Ext(outputPath))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	files, shards, err := buildCatalogShards(rows, stem)
	if err != nil {
		return err
	}
	manifest := make(map[string]any, len(catalog))
	for k, v := range catalog {
		if k != "workloads" {
			manifest[k] = v
		}
	}
	manifest["workload_shards"] = shards
	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	manifestBytes = append(manifestBytes, '\n')

	// Stage every shard before touching the published set, then swap them in.
	for _, f := range files {
		if err := os.WriteFile(filepath.Join(dir, f.name+".tmp"), f.body, 0o644); err != nil {
			return err
		}
	}
	keep := make(map[string]struct{}, len(files))
	for _, f := range files {
		if err := os.Rename(filepath.Join(dir, f.name+".tmp"), filepath.Join(dir, f.name)); err != nil {
			return err
		}
		keep[f.name] = struct{}{}
	}
	manifestTmp := outputPath + ".tmp"
	if err := os.WriteFile(manifestTmp, manifestBytes, 0o644); err != nil {
		return err
	}
	if err := os.Rename(manifestTmp, outputPath); err != nil {
		return err
	}
	// Drop shards from an earlier, larger run now that the manifest no longer
	// references them.
	return removeStaleCatalogShards(dir, stem, keep)
}

// RunWorkloadScan runs the CI-03 workload scan CLI workflow.
func RunWorkloadScan(reposRoot, outputPath string, stdout, stderr io.Writer) int {
	rows, errs, sourceRepos, required := Scan(reposRoot)
	counts := map[string]int{"conditional": 0, "go-candidate": 0, "no-go-excluded": 0, "review-gap": 0}
	for _, row := range rows {
		if fit, ok := row["fit"].(string); ok {
			if _, tracked := counts[fit]; tracked {
				counts[fit]++
			}
		}
	}
	catalog := map[string]any{
		"catalog_version": "ci03-o1-o3/v3",
		"scope":           "evidence snapshot only; no runtime cutover, deployment, secret, DNS, Cloudflare, or host mutation",
		"admission_semantics": map[string]any{
			"catalog_role":               "workload_inventory_only",
			"runtime_authority":          "ci-runners exact-head workflow trust/capability classification",
			"required_contract":          "READ_ONLY_EXACT_WORKFLOW_CLASSIFICATION_NO_ADMISSION",
			"event_semantics_duplicated": false,
		},
		"required_source_repositories": required,
		"source_repositories":          sourceRepos,
		"counts":                       counts,
		"workload_count":               len(rows),
		"errors":                       errs,
		"workloads":                    rows,
	}
	if err := WriteShardedCatalog(catalog, outputPath); err != nil {
		_, _ = fmt.Fprintf(stderr, "ci03-workload-scan: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "workloads=%d errors=%d counts=%v\n", len(rows), len(errs), counts)
	if len(errs) > 0 {
		return 1
	}
	return 0
}
