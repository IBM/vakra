# Capability 4: provided-document RAG-to-API experiment

This opt-in experiment measures the final answer when reference retrieval chunks are supplied to the agent. It selects only input items with `additional_instructions == ""` whose **final** parenthesized type contains `RAG-API`, including mixed chains such as `API-RAG-API`. Earlier turns and their reference answers remain in context as in the benchmark runner. The evaluator scores only the final turn. Providing documents up front also removes any need to discover them through an earlier API call; this is an oracle-context intervention, not a measurement of retrieval quality or of the agent's ability to choose when to retrieve.

The preparation step matches each selected item to `output/<domain>.json` by UUID, domain, final turn ID and query. It requires aligned reference tool calls and responses, at least one retriever response containing nonempty text, and a subsequent API call. Only document text, chunk ID and retriever tool name are given to the agent; reference questions, API arguments, API responses and final answers are not supplied. This structural validation does not establish that documents are complete or semantically correct. The runner saves the supplied documents with each prediction. The manifest contains document hashes and sample IDs.

Prerequisites: the benchmark Python dependencies, the configured capability 4 MCP environment, model gateway credentials and evaluator judge credentials (see `setup.md` and `evaluator/README.md`). Both the runner and evaluator use the same MCP configuration. The runner defaults to 128 shortlisted tools. For the current data, preparation selects 61 cases across 9 domains; it fails rather than silently dropping a structurally invalid case.

Preview selection without model calls:

```bash
python scripts/cap4_oracle_experiment.py --prepare-only --output /path/to/new-preview-directory
```

Run all three models sequentially, evaluating each before the next. Use a fresh output directory:

```bash
python scripts/cap4_oracle_experiment.py \
  --output /path/to/new-experiment-directory
```

To use Code Engine for both benchmark and evaluator, set `VAKRA_CAP4_URL` to the capability 4 app URL (not the browser explorer URL), in the shell or repo-root `.env`, and run:

```bash
python scripts/cap4_oracle_experiment.py \
  --tool-backend code-engine \
  --output /path/to/new-experiment-directory
```

This selects `benchmark/mcp_connection_config.ce.yaml`; `--mcp-config` overrides the configuration for both stages. A direct benchmark run can use `--mcp-config benchmark/mcp_connection_config.ce.yaml`. The hosted app must expose the domain-specific `/mcp/{domain}` streamable HTTP endpoint and the same tools and data as the reference environment.

The default dataset is `/Users/ankita/M3/v14/internal/test/capability_4_multiturn`; override it with `--data-root`. The model order is `azure/gpt-5.5` (temperature 1), `gcp/gemini-3-flash-preview` (temperature 0), then `aws/glm-5` (temperature 0). The distinct GPT temperature follows the existing local benchmark configuration; this should be considered in comparisons. The launcher stops on a process failure. To continue an existing run, pass `--resume` and the same `--output`; it validates and reuses complete domain predictions and lets the evaluator resume its completed domains. Reuse predictions only if they were produced with the intended model and tool environment; the manifest does not prove model or backend identity. It never invokes models during `--prepare-only`.

For each model, `predictions/` contains runner output; `evaluation.json` and `evaluation.errors.json` contain evaluator details; and `experiment_summary.json` records answer correctness, groundedness, per-domain and per-sample results, and runner or evaluation errors. The reported answer-correct rate excludes samples with runner failures or unresolved evaluator errors and explicitly gives the denominator. The scorer always judges answer correctness for these samples, rather than treating an exact match of tool outputs as proof of a correct final answer. Oracle document text is provided to the groundedness judge alongside replayed prediction tool responses, without inventing agent tool calls. The combined groundedness score may reflect multiple judge trials (`--k`, default 3), and is not a count of answer-correct samples. Normal, non-oracle evaluation retains its existing behavior.
