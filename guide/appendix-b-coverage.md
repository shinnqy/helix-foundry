# 附录 B：功能覆盖表、完整调用链与源码文件对照

用这份附录核对三件事：你想学的每个核心功能都在哪一章讲透了；端到端完整调用链长什么样；以及每个概念对应本仓库的哪一个真实源码文件。

---

## B.1 功能覆盖与真实源码对照表

| 核心主题 | 具体能力 | 所在章节 | 本仓库真实源码路径 |
|---|---|---|---|
| **入口与调度底座** | 单机进程启动、分层配置、逆序停机 | 2 | `backend/cmd/foundry/{main,run,config,secrets}.go` |
| | MySQL 租约队列 `claimLease` 与 `active_key` | 2 | `backend/store/store.go`, `backend/store/connector_syncs.go` |
| | 通用 Worker 心跳与优雅退回队列 | 2 | `backend/server/tasks/worker.go`, `backend/workers/foundry-sync-worker/` |
| **多源接入与连接器** | 15 种数据源接口族（`Kind`/`ChangeReader`/`SnapshotKind`/`Targeted`） | 3 | `backend/connector/{connector,changes,documents}.go` |
| | AES-256-GCM 凭证密封（带上下文 AAD） | 3 | `backend/pkg/secretbox/secretbox.go`, `backend/connector/keyring.go` |
| | SSRF & DNS Rebinding 防护 | 3 | `backend/connector/guard.go` |
| | PostgreSQL 一致性快照与 `pgoutput` CDC | 3 | `backend/connector/{postgres,postgres_changes,postgres_cdc}.go` |
| | MySQL Binlog/GTID、SaaS 退避、S3 追加检测、API 事件源 | 3 | `backend/connector/{mysql_cdc,saas,s3_changes,events}.go` |
| | 顺序无关 `Digest`、差分 `Compare` 与 `ChangeSet Merge` | 3 | `backend/snapshot/{snapshot,changes}.go` |
| | 全量/增量决策、定期对账、CDC 槽回收与快照清理 | 3 | `backend/syncer/{syncer,documents}.go` |
| **文件源与文档解析** | S3 Presigned PUT 直传与防泄漏预约 | 4 | `backend/api/documents.go`, `backend/document/document.go` |
| | 对象键自动分组（忽略湖表）与两遍流式类型格推断 | 4 | `backend/filesource/{layout,budget,table,schema,sample}.go` |
| | 表格转写与 `wazero` WASM 沙箱 PDFium | 4 | `backend/document/read/{table,pdf}.go` |
| | 字节保长 MDX 脱敏 `BlankMDX` | 4 | `backend/document/mdx.go` |
| **Ontology 建模** | 手写定义校验与 `agent_bundle` 格式 | 5 | `backend/ontology/ontology.go`, `backend/sample/acme.json` |
| | Keyed (`entity_key`) vs Named (`FoundryNormName`) 规范化 | 5 | `backend/store/model/foundry_review_decisions.go` |
| | `TableSourceID`、表映射、文档抽取路由与富化映射 | 5 | `backend/ontologyagent/routes.go`, `backend/enrichment/` |
| | 不可变版本、CAS 发布/回滚与无 LLM `Revise` 干跑 | 5 | `backend/store/ontology_versions.go`, `backend/workers/foundry-ontology-worker/revise.go` |
| **Ontology Agent 流水线** | 14 个 gRPC RPC、`ContractVersion` 锁定与 `ModelKey` 脱敏 | 6 | `backend/pb/proto/ontology_agent/v1/agent.proto`, `backend/ontologyagent/{client,key}.go` |
| | 多模型提供商解析与本地自动探测 | 6 | `backend/ai/{settings,resolve,seal}.go`, `backend/ai/detect/detect.go` |
| | 多轮交互建模（`Turn` + `needs_input` + 超时自动回答） | 6 | `backend/ontologyagent/generator.go`, `backend/agentquestion/agentquestion.go` |
| | 结构化 `Ingest` 三阶段、Diff Reload 与漂移 `Compare` | 6 | `backend/workers/foundry-graph-worker/{run,changes}.go` |
| | 文档抽取 `Extract`、S3 Artifact $0 重放与预算控制 | 6 | `backend/ontologyagent/graph.go`, `backend/workers/foundry-graph-worker/run.go` |
| **HelixDB 与知识图谱** | 控制面 `/v2/query` 客户端 | 7 | `backend/pkg/helixgateway/helixgateway.go` |
| | 读写 `graphproxy.Proxy`、租约硬围栏与 429/503 退避 | 7 | `backend/graphproxy/graphproxy.go`, `backend/workers/foundry-graph-worker/task.go` |
| | 只读 `graphproxy.ReadProxy` 防 JSON 重复键走私 | 7 | `backend/graphproxy/readonly.go` |
| | 实体/关系/`FoundryEvidence`/`FoundryReview` 模型与 4 处直读 | 7 | `src/shared/foundry-labels.ts`, `backend/ontologyagent/asking.go`, `backend/api/reviews*.go` |
| **数据治理** | 5 类审核决策、跨文档 `Alias`、原位 `resend` 与 ROI 排序 | 8 | `backend/api/review_decisions.go`, `backend/workers/foundry-graph-worker/decisions.go`, `src/web/areas/reviews/queue.ts` |
| | 自愈审计 `Audit`、自适应页减半与聪明忽略 | 8 | `backend/workers/foundry-heal-worker/run.go`, `backend/store/model/foundry_heal.go` |
| | 自动化工作流 DAG 校验、防自环与链深控制 | 8 | `backend/automation/{spec,trigger,action,run}.go`, `backend/workers/foundry-automation-worker/task.go` |
| | 默认拒绝拦截器、数据源级授权与部分 Load 属性扣留 | 8 | `backend/access/{access,rules,grants}.go`, `backend/api/access.go` |
| **图探索与溯源高亮** | `foundry-read` 7 类实时规则读取与防环证明树解析 | 9 | `backend/services/foundry-read/read.go`, `src/shared/foundry-read.ts` |
| | 可读名、Stamp 过滤、Hub 采样、超级节点探针与三层搜索 | 9 | `src/web/areas/explore/{naming,model}.ts`, `src/web/areas/explore/explorer/lib/{queries,seeding}.ts` |
| | Records 有界分页表格 | 9 | `src/web/areas/records/{model,queries}.ts` |
| | UTF-8→UTF-16 偏移对齐、MDX 还原与 `rehypeMarks` 高亮 | 9 | `src/web/areas/documents/{model,marks}.ts` |
| **业务层召回** | 多步 `Ask` 流式落库、限流 Boost 与 8 类可验证引用 | 10 | `backend/workers/foundry-ask-worker/run.go`, `backend/boost/boost.go`, `contract/ontology_agent/ask_result.json` |
| | MCP 38 工具、两阶段确认与 `untrustedContentNotice` | 10 | `backend/integration/{foundry,foundry_actions,foundry_workflows}.go` |
| | HTTP Ask 幂等长轮询与 Python 标准库客户端 | 10 | `backend/integration/http.go`, `backend/local/integration.go`, `examples/ask_tool.py` |
| | Founder 内嵌助手与本地 Claude/Codex 沙箱 `agent-host` | 10 | `backend/agent/{loop,tools}.go`, `agent-host/src/run.ts` |
| | 实时看板与脱敏公开快照 | 10 | `backend/dashboard/{spec,snapshot}.go` |
| **六层评测与质量门禁** | LLM-as-a-Judge 用例评估 `Assess` 与 5 阶段漏斗 | 11 | `backend/workers/foundry-ask-worker/assess.go`, `backend/api/workflow_insights.go`, `contract/ontology_agent/assess_result.json` |
| | 审核队列 1/10 分层抽样、5% 双盲复核与服务端权威打标 | 11 | `src/web/areas/reviews/queue.ts`, `backend/api/review_labels.go`, `backend/store/model/foundry_review_labels.go` |
| | 本体编辑 `ReviseEval` 与三臂噪声标定门禁 `Check` | 11 | `backend/ontologyagent/revise.go`, `contract/ontology_agent/check_result.json` |
| | 5 角色模型能力活体探针 `Probe` 与 `llm.CheckTools` | 11 | `backend/workers/foundry-ask-worker/probe.go`, `backend/agent/llm/check.go` |
| | 双向 Schema 契约验证、Docker 全栈与真实 CLI 对抗测试 | 11 | `mock/agent-contract.ts`, `tests/unit/agent-contract.test.ts`, `tests/stack/run.sh`, `agent-host/test/real-*.test.ts` |

---

## B.2 从一条业务数据进入，到外部 Agent 拿到带引用答案并完成评测的完整调用链

```text
[1] 多源接入与文档准备（第 3、4 章）
POST /v1/connectors → secretbox.Seal(AAD="connector:<id>") → Guard 验 IP → QueueSync (active_key=1)
└─ foundry-sync-worker: claimLease (SKIP LOCKED)
   └─ syncer.Run → Discover → readMode(changes vs full)
      ├─ full:    Start(导出 PG 快照/CDC 槽) → SourceSnapshot → snapshot.Writer → Digest 未变则跳过 / 变化则 Compare → 上传 S3
      └─ changes: Changes(WAL 回查主键) → ChangeSet.Merge → 新快照 + Delta 批次 → 标记下游 OweFoundryRefreshes
POST CreateDocument → Presigned PUT 直传 S3 → CompleteUpload (Verify SHA-256) → foundry-document-worker
   └─ CSV/Parquet → filesource 两遍 Scan → rows.jsonl.gz  |  PDF → wazero WASM PDFium → \f 分页 .txt

[2] Ontology 交互建模与发布（第 5、6 章）
POST /v1/ontologies/{id}/generations → QueueGeneration (active_key=1)
└─ foundry-ontology-worker: SnapshotCache 暂存表与样本文件到 /work
   └─ Agent.Turn (gRPC 127.0.0.1 + x-foundry-model-key)
      ├─ needs_input → 存 turn_state & questions → 人回答 :answer（或 7 天自动采纳推荐项）→ 下一轮 Turn
      └─ done (Rules.Evaluated == Rules.Count) → 写入不可变 ontology_versions (ontology.toml + mappings.toml)
POST :revise → Agent.Revise (挂只读 ReadProxy 在当前 Load 干跑 Datalog → 输出 EvidenceCard)

[3] 构建 HelixDB 知识图谱（第 6、7 章）
POST /v1/ontologies/{id}/loads → foundry_load_jobs (active_key=1, LoadID == JobID)
└─ foundry-graph-worker: Pin Sources → 起临时 graphproxy.Proxy (租约硬围栏 Lease - HelixTimeoutSecs)
   ├─ Ingest (Create Pass → Resolve Pass → Sweep Pass) 或 Apply (FitsChangeFile → Diff Reload)
   │  └─ Proxy 校验令牌与头白名单 → helixgateway.Client POST /v2/query → HelixDB
   │     写入：业务点/边(带 foundry_load, entity_key/norm_name, <prop>__nn) + FoundryEvidence + FoundryViolation
   └─ Extract (下载 S3 制品 $0 重放 / 预算内抽新文档，artifact 先落 S3)
      └─ 写入：新实体/属性/边 + FoundryEvidence(FOUNDRY_FROM_SECTION) + FoundryReview(FOUNDRY_CONCERNS)

[4] 数据治理、图探索、业务召回与持续评测（第 8、9、10、11 章）
├─ 治理：审核队列 (1/10 分层抽样 + 5% 双盲) → 5 类决策 + AskingQuery 跨文档广播 → GraphWorker resend ($0 原位回写)
│       夜间 HealWorker → Agent.Audit (自适应页减半) → Suggestions (2x 支持/新拼写重新浮现) → 驱动下一版建模
├─ 探索：POST :read → foundry-read → ReadProxy (防重复键走私) → Agent.Read (7 类读取 + 证明树)
│       Explorer (Hub 采样 + count(limit(out,1001)) 防超级节点) / Records (range 分页) / Documents (utf16At + rehypeMarks)
├─ 召回：POST /v1/ontologies/{id}/ask (Idempotency-Key + 25s 长轮询 200/202) 或 /mcp (38 工具 + 两阶段确认)
│       └─ foundry-ask-worker: boost + ReadProxy → Agent.Ask → 500ms 刷事件 → 撤权复验 → 输出 8 类可验证 Citation
└─ 评测：用例运行结束 → AskWorker.assessor → Agent.Assess → 逐句 claims + gaps + verdict → 5 阶段漏斗洞察
```
