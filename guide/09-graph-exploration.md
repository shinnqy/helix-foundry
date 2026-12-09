# 第 9 章：图探索后端、实时规则读取与来源证据

用户点开一个客户时，需要知道这条记录属于哪一次加载，还要能沿某个字段回到证据。本章选择 Explorer 支持的 typed read 路径，追一遍“读实体，再读该实体的证据”。

在同一个学习目录执行 `step support 09 "$LEARN"`，用 `step files 09` 查看编辑位置。

## 9.1 从点击对象到一个有边界的读请求

`Account` 的业务键为 `account_id`，`ACC-1023` 能找到 Brightmoor。图上的 `entity.id` 使用引擎定义的键编码；实际请求应取页面或上次查询返回的 entity ref。以下示例展示按字符串主键编码的 Acme Account，外层 `readsJson` 是字符串，里面才是操作数组。普通成员的 Explorer 也可以直接经过数据库查询代理；受来源授权约束的视图使用 typed reads。[Explorer 两种读取方式](../src/web/areas/explore/typed-reads.ts) · [数据库代理调用方](../src/web/areas/explore/database-query.ts)

```bash
ONT=$(cat "$LAB/ontology-url")
LOAD=$(cat "$LAB/load-id")
jq -n --arg id 'sACC-1023' '
  [{entity:{type:"Account",id:$id}},{evidence:{entity:{type:"Account",id:$id},limit:10}}]
  | {readsJson:tojson}' > "$LAB/read.json"
```

## 9.2 `ReadFoundryGraph` 怎样保证读到正确的版本

从 `loadId` 查到 `VersionID`，再打开这个版本的本体定义。即使另一个版本刚成为 current，这次请求仍应按当前所读 load 的规则解释。服务也检查请求中的读种类和数量；当调用者只获准看部分来源时，还要传入可见范围。这和第 2 章的站点登录是不同层次的职责。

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

沿 `FoundryRead.Read` 进入独立读取服务。`reader.Read` 解析读操作，申请工作区并发额度，取得该库的只读代理，调用引擎后解析结果。`workspaceLimit.acquire` 返回释放函数：顺着 `defer` 可以看到一次失败的请求也会还回名额。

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

## 9.3 验证实体和证据的返回路径

先运行包内测试。`TestRead` 通过真实 gRPC 客户端和只读代理测试请求、引擎响应及错误传播，使用固定的外部响应。`TestWorkspaceLimit` 验证占用和释放。查看 `typed-reads.ts` 的 `evidence` 调用，比较源行和文档引用怎样带回界面。

```bash
go -C "$LEARN/backend" test -count=1 ./services/foundry-read -run 'Test(Read|WorkspaceLimit)$'
go -C "$LEARN/backend" test -count=1 ./api -run '^TestReadFoundryGraph$'
step check 09 "$LEARN"
```

在已有可查询 Acme load 的部署上，运行 `foundry_api "$ONT/loads/$LOAD:read" -d @"$LAB/read.json" | jq '.resultJson | fromjson'`，核对其中每个读操作的 outcome。基础实验在第 8 章得到的是受理中的 load，包测试才是此处的成功路径检查。若一个文档名对应多个候选实体，下一章再看审核员如何做出可追溯的选择。

[上一章 · HelixDB 接入、图谱加载与增量刷新](08-helixdb-and-knowledge-graph.md)

[下一章 · 数据治理闭环、审核回写与决定复用](10-data-governance.md)
