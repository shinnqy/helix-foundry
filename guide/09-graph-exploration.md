# 第 9 章：图探索后端、实时规则读取与来源证据

**上一章留下的问题**：第 8 章把表和文档写进 HelixDB 以后，用户终于可以在 Explorer 里点开 Brightmoor（`ACC-1023`）查看属性、Datalog 派生规则和来源证据了。但把图数据暴露给交互式读取，立刻遇到三个生产难题：
1. **不能读错版本**：如果此时管理员刚把本体当前版本切到了 `v2`，但图里正在服务的 `loadId` 还是用 `v1` 加载的，用 `v2` 的规则去解释 `v1` 的图就会出现字段错位或规则报错；
2. **必须守住只读边界与来源可见性**：读路径绝不能把写权限交给引擎；而受限成员（Grantee）只被授权看部分表或文档集，必须把可见范围（`Visibility`）准确传给读引擎裁剪结果；
3. **防止“吵闹的邻居”打爆服务**：Datalog 规则推理是 CPU 密集型计算，必须按工作区硬性隔离并发配额，避免某个工作区开 20 个探索标签页把整个读服务拖死！

## 由外往里改：本章在全局中的位置

Explorer 支持两种读取路径：普通成员的原始图探索可直接经过数据库查询代理（[database-query.ts](../src/web/areas/explore/database-query.ts)）；而带规则计算、证据溯源或受来源授权约束的视图，走的是本章要写实的 **typed reads**（[typed-reads.ts](../src/web/areas/explore/typed-reads.ts)）：

```text
POST /ontologies/{id}/loads/{loadId}:read
    │
    ▼
api.Service.ReadFoundryGraph
    ├─► 校验 readsJson（ParseReads）+ 按 load.VersionID 取出匹配版本的 ontology.toml
    ├─► 若为受限成员：按 loadId 校验授权并拼装 VisibilityJson + MappingsToml
    └─► gRPC FoundryRead.Read ─► services/foundry-read (独立读服务)
                                   ├─► workspaceLimit.acquire()（按工作区并发限流 + defer 必还）
                                   ├─► graphproxy.BindRead + Register(callCtx) 签发随请求销毁的只读 Token
                                   └─► Agent.Read ─► 校验响应大小（MaxResultBytes）与顺序（CheckReadResult）
```

## 本章任务卡

| 维度 | 说明 |
| --- | --- |
| **要解决什么** | 沿“读客户实体 + 查该实体来源证据”的 typed read 路径，解决版本绑定、受限成员可见性裁剪、短期只读代理隔离以及每工作区并发配额保护 |
| **要实现什么** | 动手实现 3 个函数（均为固定提交）：`api.Service.ReadFoundryGraph`、`services/foundry-read.reader.Read`、`services/foundry-read.workspaceLimit.acquire` |
| **要调用什么** | `ontologyagent.ParseReads` / `CheckReadResult`、`graphproxy.BindRead` / `ReadProxy.Register`、`access.GranteeFrom` |
| **为什么这样做** | ① 读服务独立拆成 `foundry-read` 角色运行（只持只读代理、无密钥无写卷），与主控制面隔离 CPU 尖峰；② `workspaceLimit.acquire` 返回由 `sync.Once` 保护的 `release` 闭包，确保异常路径不漏还配额、重复调用也不扣成负数 |

在同一个学习目录执行准备命令，查看本章需要动手填写的位置：

```bash
step support 09 "$LEARN"
step files 09
```

## 9.1 从点击对象到一个有边界的读请求

`Account` 的业务键是 `account_id`，Brightmoor 对应的字符串键在引擎编码里写作 `sACC-1023`（真实前端请求应始终使用页面或上一次查询返回的 entity ref）。注意一个协议细节：外层的 `readsJson` 字段本身是一个 JSON 字符串，解开里面才是本次要批量执行的读操作数组（例如同时发起 `entity` 和 `evidence` 两条读操作）：

```bash
ONT=$(cat "$LAB/ontology-url")
LOAD=$(cat "$LAB/load-id")
jq -n --arg id 'sACC-1023' '
  [{entity:{type:"Account",id:$id}},{evidence:{entity:{type:"Account",id:$id},limit:10}}]
  | {readsJson:tojson}' > "$LAB/read.json"
```

## 9.2 `ReadFoundryGraph`：怎样保证读到正确的版本与可见范围

在 `backend/api/read.go` 实现 `ReadFoundryGraph`。留意它与第 2 章站点登录的职责分层——这里保护的是**具体某次 `load` 的数据版本一致性**与**数据源级细粒度授权**。

<details>
<summary>api/read.go · (s *Service) ReadFoundryGraph（动手实现，固定提交）</summary>

<!-- implement: backend/api/read.go -->

```go
func (s *Service) ReadFoundryGraph(ctx context.Context, req *foundryv1.ReadFoundryGraphRequest) (*foundryv1.ReadFoundryGraphResponse, error) {
	if s.deps.FoundryRead == nil {
		return nil, status.Error(codes.Unavailable, "graph reads are not available here")
	}
	if req.GetLoadId() == "" {
		return nil, status.Error(codes.InvalidArgument, "load_id is required")
	}
	if _, err := ontologyagent.ParseReads(req.GetReadsJson()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	o, err := s.liveFoundryOntology(ctx, req.GetWorkspaceId(), req.GetOntologyId())
	if err != nil {
		return nil, err
	}
	run, err := s.trackedRun(ctx, o.WorkspaceID, o.ID, req.GetWorkflowRunId())
	if err != nil {
		return nil, err
	}
	if granted, ok := granteeLoad(ctx); ok && req.GetLoadId() != granted.LoadID {
		return nil, status.Error(codes.NotFound, "load not found")
	}
	load, err := s.deps.DB.GetFoundryLoad(ctx, o.ID, req.GetLoadId())
	switch {
	case errors.Is(err, foundrystore.ErrNotFound) || err == nil && load.Status == foundrymodel.FoundryLoadDeleted:
		return nil, status.Error(codes.NotFound, "load not found")
	case err != nil:
		return nil, status.Errorf(codes.Internal, "get load: %v", err)
	case load.Status == foundrymodel.FoundryLoadDeleting || load.Status == foundrymodel.FoundryLoadDeleteFailed:
		return nil, status.Error(codes.FailedPrecondition, "the load is being deleted")
	}
	v, err := s.loadOntologyVersion(ctx, o.ID, load.VersionID)
	if err != nil {
		return nil, err
	}
	var def ontologyagent.Definition
	if err := json.Unmarshal(v.Definition, &def); err != nil || v.Format != foundrymodel.OntologyFormatAgentBundle {
		return nil, status.Errorf(codes.Internal, "the load's version %s is not an ontology agent draft", v.ID)
	}
	read := &foundryreadv1.ReadRequest{
		WorkspaceId: o.WorkspaceID, OntologyId: o.ID, LoadId: load.ID, OntologyVersion: load.OntologyVersion(),
		OntologyToml: def.OntologyTOML, ReadsJson: req.GetReadsJson(),
	}
	if granted, ok := granteeLoad(ctx); ok && granted.Partial {
		g, _ := access.GranteeFrom(ctx)
		if read.VisibilityJson, err = s.granteeVisibility(ctx, g, load.ID); err != nil {
			return nil, err
		}
		read.MappingsToml = def.MappingsTOML
	}
	out, err := s.deps.FoundryRead.Read(ctx, read)
	if err != nil {
		return nil, err
	}
	s.track(ctx, run, &foundrymodel.FoundryWorkflowRead{
		LoadID: load.ID, Reads: json.RawMessage(req.GetReadsJson()), Result: json.RawMessage(out.GetResultJson()),
	})
	return &foundryv1.ReadFoundryGraphResponse{ResultJson: out.GetResultJson()}, nil
}
```

</details>

**逐行看 `ReadFoundryGraph`：**
1. **先用 `ontologyagent.ParseReads` 在 API 层前置验参**：格式不对、操作种类非法或超过单次最大读数量（`MaxReads`）直接 `InvalidArgument` 挡回，绝不浪费一次到 `foundry-read` 的 gRPC 往返和并发槽位。
2. **`s.loadOntologyVersion(ctx, o.ID, load.VersionID)`（而不是 `o.CurrentVersionID`！）**：哪怕管理员刚发布了新版本体，只要当前查询针对的是旧 `load.ID`，就必须用当初写入这份图的那份 `load.VersionID` 的 `OntologyTOML` 来解释它。
3. **受限成员可见性隔离（`granted.Partial`）**：如果调用者只被授权了部分表或文档集，除了传 `VisibilityJson`，还必须一并传 `MappingsToml`，这样读引擎才知道每张被隐藏的源表对应哪些实体与属性。
4. **`s.track(ctx, run, ...)`**：如果本次读操作关联了某个工作流运行（`WorkflowRunId`），顺手把读输入和结果记进运行轨迹，供第 12 章的质量评测回放！

## 9.3 独立读服务与工作区并发隔离：`reader.Read` 与 `workspaceLimit.acquire`

沿 `s.deps.FoundryRead.Read` 进入独立服务 `backend/services/foundry-read/read.go`，依次实现 `Read` 和 `acquire`：

<details>
<summary>services/foundry-read/read.go · (r *reader) Read（动手实现，固定提交）</summary>

<!-- implement: backend/services/foundry-read/read.go -->

```go
func (r *reader) Read(ctx context.Context, req *foundryreadv1.ReadRequest) (*foundryreadv1.ReadResponse, error) {
	if req.GetWorkspaceId() == "" || req.GetOntologyId() == "" || req.GetLoadId() == "" || req.GetOntologyVersion() == "" || req.GetOntologyToml() == "" {
		return nil, status.Error(codes.InvalidArgument, "workspace_id, ontology_id, load_id, ontology_version and ontology_toml are required")
	}
	reads, err := ontologyagent.ParseReads(req.GetReadsJson())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	release, ok := r.limit.acquire(req.GetWorkspaceId())
	if !ok {
		return nil, status.Errorf(codes.ResourceExhausted, "the workspace already runs %d graph reads; try again when one ends", r.limit.max)
	}
	defer release()
	infoCtx, cancelInfo := context.WithTimeout(ctx, agentReadyWait)
	info, err := r.agent.Info(infoCtx)
	cancelInfo()
	if err != nil {
		log.From(ctx).Warn("foundry-read: the ontology agent is unavailable", "err", err)
		return nil, status.Error(codes.Unavailable, "the graph reader is unavailable; try again")
	}
	if info.GetContractVersion() != ontologyagent.ContractVersion {
		return nil, status.Errorf(codes.FailedPrecondition, "the graph reader speaks contract %s, not %s", info.GetContractVersion(), ontologyagent.ContractVersion)
	}
	binding, err := graphproxy.BindRead(ctx, r.db, r.dbs, req.GetWorkspaceId(), req.GetOntologyId())
	if err != nil {
		return nil, err // gRPC statuses: NotFound, FailedPrecondition, Unavailable
	}
	budget := ontologyagent.DefaultReadBudget
	callCtx, cancel := context.WithTimeout(ctx, time.Duration(budget.WallMS)*time.Millisecond+readTail)
	defer cancel() // ends the token and any of the call's reads still in flight
	// The call ends well within graphproxy.RecheckEvery, so its binding is not checked again.
	token, err := r.proxy.Register(callCtx, binding, nil)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "register read: %v", err)
	}
	var visibility *ontologyagent.Visibility
	if raw := req.GetVisibilityJson(); raw != "" {
		visibility = &ontologyagent.Visibility{}
		if err := json.Unmarshal([]byte(raw), visibility); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "visibility_json: %v", err)
		}
	}
	body, err := json.Marshal(ontologyagent.ReadRequest{
		RequestID: id.New(), Database: binding.TenantID, Load: req.GetLoadId(), OntologyTOML: req.GetOntologyToml(),
		OntologyVersion: req.GetOntologyVersion(),
		Helix: ontologyagent.HelixTarget{
			URL: r.proxy.URL(), Token: token, MaxRequestBytes: graphproxy.MaxRequestBytes, TimeoutSecs: helixTimeoutSecs,
		},
		AsOf: r.now().UTC().Format(time.DateOnly), Budget: budget, Reads: reads,
		Visibility: visibility, MappingsTOML: req.GetMappingsToml(),
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "encode read: %v", err)
	}
	result, err := r.agent.Read(callCtx, body)
	if err != nil {
		return nil, agentError(ctx, err)
	}
	if len(result) > MaxResultBytes {
		return nil, status.Errorf(codes.ResourceExhausted, "the reads' result is %d KiB, past the %d MiB a read returns; ask for fewer reads at once",
			len(result)>>10, MaxResultBytes>>20)
	}
	if err := ontologyagent.CheckReadResult(result, reads); err != nil {
		log.From(ctx).Error("foundry-read: unreadable result from the ontology agent", "err", err)
		return nil, status.Error(codes.Internal, "the graph reader returned a result Helix can't read")
	}
	return &foundryreadv1.ReadResponse{ResultJson: string(result)}, nil
}
```

</details>
<details>
<summary>services/foundry-read/read.go · (l *workspaceLimit) acquire（动手实现，固定提交）</summary>

<!-- implement: backend/services/foundry-read/read.go -->

```go
func (l *workspaceLimit) acquire(workspaceID string) (release func(), ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.running[workspaceID] >= l.max {
		return nil, false
	}
	l.running[workspaceID]++
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			if l.running[workspaceID]--; l.running[workspaceID] == 0 {
				delete(l.running, workspaceID)
			}
		})
	}, true
}
```

</details>

**逐行看 `reader.Read` 与 `workspaceLimit.acquire`：**
1. **`defer cancel()` 自动吊销只读代理令牌**：`r.proxy.Register(callCtx, binding, nil)` 把一次性只读 Token 的生命周期死死绑定在 `callCtx`（超时设为 `budget.WallMS + readTail`）上——一旦这次读请求结束或超时，Token 立刻作废，外部引擎不可能拿着旧 Token 继续偷查图库。
2. **`AsOf: r.now().UTC().Format(time.DateOnly)`**：所有 Datalog 规则里涉及的 `today`（比如判断 Brightmoor 合同是否临近 30 天通知截止日）统一由后端按 UTC 当日注入，避免跨机器时区偏差。
3. **`MaxResultBytes` + `CheckReadResult` 双校验**：先拦住超大结果防止撑爆 gRPC 缓冲区，再校验引擎返回的结果数量与种类顺序是否与请求中的 `reads` 逐一对应，不轻信外部引擎输出。
4. **`workspaceLimit.acquire` 的两个好习惯**：用 `sync.Once` 防止重复调用 `release()` 把并发计数扣成负数；计数归零后立刻 `delete(l.running, workspaceID)`，防止几万个历史工作区把 map 撑成内存泄漏！

## 9.4 验收：验证实体与证据的返回路径与并发配额

运行包内测试与源码核对：`TestRead` 会通过真实 gRPC 客户端和只读代理验证完整请求链路、引擎响应与错误透传；`TestWorkspaceLimit` 验证并发额度占用、超限拒绝与释放；`TestReadFoundryGraph` 验证 API 层版本绑定与受限成员可见性注入：

```bash
go -C "$LEARN/backend" test -count=1 ./services/foundry-read -run 'Test(Read|WorkspaceLimit)$'
go -C "$LEARN/backend" test -count=1 ./api -run '^TestReadFoundryGraph$'
step check 09 "$LEARN"
```

> **在已有完整可查询 Acme load 的部署上**，还可以直接发送前面准备好的 `$LAB/read.json` 观察真实响应，并对照 [typed-reads.ts](../src/web/areas/explore/typed-reads.ts) 看源行与文档引用如何带回前端界面：
> ```bash
> foundry_api "$ONT/loads/$LOAD:read" -d @"$LAB/read.json" | jq '.resultJson | fromjson'
> ```
> （在无外部引擎的基础实验环境里，第 8 章的 load 停在受理状态，以上包内测试即为本章的完整成功路径检查。）

### 常见排障

| 现象 | 原因 | 排查方法 |
| --- | --- | --- |
| `TestWorkspaceLimit` 报重复释放后计数异常 | `release` 闭包未用 `sync.Once` 包裹 | 检查 `services/foundry-read/read.go` 中 `acquire` |
| `TestReadFoundryGraph` 在切换 `CurrentVersionID` 后读错定义 | `loadOntologyVersion` 误传了 `*o.CurrentVersionID` 而非 `load.VersionID` | 检查 `api/read.go` 中读取版本的参数 |
| `TestRead` 报 `Visibility` 解析失败 | 漏了 `if raw := req.GetVisibilityJson(); raw != ""` 判空 | 检查 `reader.Read` 中反序列化分支 |

**新的症状出现了**：现在图探索已经能沿着 `loadId` 查出实体、规则和来源证据了。但从非结构化合同里抽取出来的实体名常常不是标准主键——比如合同里写了个简称“Brightmoor”，图里却有两个相似的客户候选，或者两份文档对同一个字段给出了冲突的值！审核员怎么在不串版的前提下查看原文和候选、做出可追溯的审核决定，并且让这个决定**在下次重新抽取时自动复用、不再反复弹窗打扰人**？第 10 章，我们打通**数据治理闭环、审核回写与决定复用**！

[上一章 · HelixDB 接入、图谱加载与增量刷新](08-helixdb-and-knowledge-graph.md)

[下一章 · 数据治理闭环、审核回写与决定复用](10-data-governance.md)
