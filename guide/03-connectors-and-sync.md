# 第 3 章：多源数据接入与 PostgreSQL 连接器

**上一章留下的问题**：第 2 章的 `cmd/foundry` 只是一个能探活和停机的空骨架，还没有挂载业务 API、没有数据库，也没办法接触外部数据源。现在管理员拿到了 Acme 公司的只读 PostgreSQL 账号，想在 Add data 页面先点“测试连接”看看库里有哪些表和主外键，确认无误后再“保存连接”——而且要求服务重启之后，还能用同一个连接 ID 安全取回配置，绝不能在数据库里明文存密码，也不能被恶意 URL 诱导去扫描云上内网元数据（SSRF / DNS Rebinding）。

## 由外往里改：本章在全局中的位置

在 [data-api.ts](../src/web/areas/data/data-api.ts) 可以看到前端发出的两个请求：`/connectors:test`（POST 配置，返回发现的表）与 `/connectors`（POST 名称与配置，返回持久化后的连接器）；它们都定义在 [Foundry REST 契约](../contract/foundry.swagger.json) 的 `/v1/workspaces/{workspaceId}/foundry` 下。启动时 `newFront` 会把目录服务和 Foundry REST/gRPC 服务挂入第 2 章的 `serve(..., []component{f})`。

```text
测试: POST /connectors:test ─► api.Service.TestConnector ─► sourceFromProto ─► testSource
                                                                                   │
                                                             ┌─────────────────────┘
                                                             ▼
                                                  postgresKind.Discover ─► Guard.DialContext ─► Acme PG（pg_catalog 读表/列/主外键）

保存: POST /connectors ──────► api.Service.CreateConnector ─► testSource（再次核验）
                                                             ├─► secretbox.Keyring.Seal(AAD=connectorId)
                                                             └─► DB.CreateConnector ─► MySQL
```

## 本章任务卡

| 维度 | 说明 |
| --- | --- |
| **要解决什么** | 打通“测试连接发现表结构（含主外键）→ 拦截内网 SSRF/DNS Rebinding → 凭证防篡改加密落库 → 重启后可查回”的完整数据接入入口 |
| **要实现什么** | 动手实现 5 个函数：`api.Service.TestConnector`（固定提交）、`postgresKind.Discover`（本章实现）、`connector.Guard.DialContext`（固定提交）、`api.Service.CreateConnector`（本章实现）、`secretbox.Keyring.Seal`（固定提交） |
| **要调用什么** | `pgx`（连接 PostgreSQL）、`crypto/aes` + `cipher.NewGCM`（AES-256-GCM 密封）、`store.NewMySQL` + `local.Migrate` + `directory`（MySQL 持久化与本地工作区） |
| **为什么这样做** | ① 用 `pg_catalog.pg_constraint` 而非 `information_schema` 读主外键，否则只读账号看不到约束；② `DialContext` 先解析再直拨已验 IP，封死 DNS Rebinding；③ 密文 AAD 绑定 `connectorId`，即使数据库被拖库复制密文到另一个连接也解不开 |

在同一个学习目录执行准备命令，查看本章需要动手填写的位置：

```bash
step support 03 "$LEARN"
step files 03
```

## 3.1 沿“测试连接”进入 PostgreSQL：`TestConnector` 与 `Discover`

先看入口 `TestConnector` 要解决的两个问题：请求里带的是 proto 格式的 `postgres` 配置，应该交给哪个驱动处理？驱动发现的表结构又怎么转回 proto 交还给页面？`sourceFromProto` 从连接器目录里挑出对应驱动并拆出配置与密钥，`testSource` 校验该连接器类型可用后，调用驱动的 `Discover`。

在 `backend/api/connectors.go` 实现 `TestConnector`：

<details>
<summary>api/connectors.go · (s *Service) TestConnector（动手实现，固定提交）</summary>

<!-- implement: backend/api/connectors.go -->

```go
func (s *Service) TestConnector(ctx context.Context, req *foundryv1.TestConnectorRequest) (*foundryv1.TestConnectorResponse, error) {
	catalog, _, err := s.connectors(req.GetWorkspaceId())
	if err != nil {
		return nil, err
	}
	kind, src, _, err := sourceFromProto(catalog, req.GetConfig())
	if err != nil {
		return nil, err
	}
	settings, discovery, err := s.testSource(ctx, req.GetWorkspaceId(), kind, src)
	if err != nil {
		return nil, err
	}
	cfg, err := configToProto(kind.Name(), settings)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "read connector settings: %v", err)
	}
	return &foundryv1.TestConnectorResponse{Discovery: discoveryToProto(discovery), Config: cfg}, nil
}
```

</details>

**逐行看 `TestConnector`：**
- **`s.connectors(req.GetWorkspaceId())`**：统一入口同时取出连接器目录和密钥环，若工作区未启用连接器功能直接在此拦截；测试阶段无需密封密钥，所以忽略第二个返回值 `keyring`。
- **回传归一化后的 `Config`**：`testSource` 会规范化默认字段（如默认 schema `public`、默认端口 `5432`），通过 `configToProto` 一起返给前端，避免保存时前后端口径不一致。

接着顺着 `testSource` 走进 `postgresKind.Discover`。读到表名后，必须再多问一句：**怎样让下游的 Ontology 建模知道两张表之间存在关联，而不必靠猜列名去蒙 `subscriptions.account_id`？** 答案是在发现阶段就把列类型、主键和外键一次性查齐。注意：这一次连接只读元数据，表里那 120 个席位的业务行还没有被复制。

在 `backend/connector/postgres.go` 实现 `Discover`：

<details>
<summary>connector/postgres.go · (k *postgresKind) Discover（动手实现，本章实现）</summary>

<!-- stage: backend/connector/postgres.go -->

```go
func (k *postgresKind) Discover(ctx context.Context, src Source) (Discovery, error) {
	var s DatabaseSettings
	if err := json.Unmarshal(src.Settings, &s); err != nil {
		return Discovery{}, invalid("database settings are malformed")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	conn, err := k.connect(ctx, s, src.Secret)
	if err != nil {
		return Discovery{}, connectFailure(err)
	}
	defer conn.Close(context.Background())

	tables := newTableSet()
	if err := pgRows(ctx, conn, `SELECT table_name FROM information_schema.tables
WHERE table_schema=$1 AND table_type='BASE TABLE'`, []any{s.Schema}, func(r pgx.Rows) error {
		var name string
		if err := r.Scan(&name); err != nil {
			return err
		}
		tables.table(name)
		return nil
	}); err != nil {
		return Discovery{}, connectFailure(err)
	}
	if err := pgRows(ctx, conn, `SELECT table_name, column_name, data_type, is_nullable FROM information_schema.columns
WHERE table_schema=$1 ORDER BY table_name, ordinal_position`, []any{s.Schema}, func(r pgx.Rows) error {
		var table, column, typ, nullable string
		if err := r.Scan(&table, &column, &typ, &nullable); err != nil {
			return err
		}
		if t, ok := tables.byName[table]; ok {
			t.Columns = append(t.Columns, Column{Name: column, Type: typ, Nullable: nullable == "YES"})
		}
		return nil
	}); err != nil {
		return Discovery{}, connectFailure(err)
	}
	// Keys come from pg_catalog: information_schema shows constraints only to a
	// table's owner or a user with more than SELECT, and customers connect readers.
	if err := pgRows(ctx, conn, `SELECT c.relname, a.attname
FROM pg_constraint con
JOIN pg_class c ON c.oid=con.conrelid
JOIN pg_namespace n ON n.oid=c.relnamespace
CROSS JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord)
JOIN pg_attribute a ON a.attrelid=con.conrelid AND a.attnum=k.attnum
WHERE con.contype='p' AND n.nspname=$1
ORDER BY c.relname, k.ord`, []any{s.Schema}, func(r pgx.Rows) error {
		var table, column string
		if err := r.Scan(&table, &column); err != nil {
			return err
		}
		if t, ok := tables.byName[table]; ok {
			t.PrimaryKey = append(t.PrimaryKey, column)
		}
		return nil
	}); err != nil {
		return Discovery{}, connectFailure(err)
	}
	if err := pgRows(ctx, conn, `SELECT c.relname, a.attname, rc.relname, ra.attname
FROM pg_constraint con
JOIN pg_class c ON c.oid=con.conrelid
JOIN pg_namespace n ON n.oid=c.relnamespace
JOIN pg_class rc ON rc.oid=con.confrelid
JOIN pg_namespace rn ON rn.oid=rc.relnamespace
CROSS JOIN LATERAL unnest(con.conkey, con.confkey) WITH ORDINALITY AS k(attnum, refattnum, ord)
JOIN pg_attribute a ON a.attrelid=con.conrelid AND a.attnum=k.attnum
JOIN pg_attribute ra ON ra.attrelid=con.confrelid AND ra.attnum=k.refattnum
WHERE con.contype='f' AND n.nspname=$1 AND rn.nspname=$1
ORDER BY c.relname, con.conname, k.ord`, []any{s.Schema}, func(r pgx.Rows) error {
		var table, column, refTable, refColumn string
		if err := r.Scan(&table, &column, &refTable, &refColumn); err != nil {
			return err
		}
		if t, ok := tables.byName[table]; ok {
			t.ForeignKeys = append(t.ForeignKeys, ForeignKey{Column: column, ReferencedTable: refTable, ReferencedColumn: refColumn})
		}
		return nil
	}); err != nil {
		return Discovery{}, connectFailure(err)
	}
	return tables.discovery(s.Tables)
}
```

</details>

**逐行看 `Discover`（三个经典 PostgreSQL 工程坑）：**
1. **为什么主外键不查 `information_schema.table_constraints`，而要手写 `pg_constraint` 联查？** 因为 PostgreSQL 的 `information_schema` 视图出于 SQL 标准权限规定，对**非表拥有者且仅有 `SELECT` 权限的只读用户**（就像本例的 `acme_reader`！）会静默隐藏主外键约束！改查底层系统目录 `pg_catalog.pg_constraint` 才能确保只读账号完整看到主键和外键。
2. **`CROSS JOIN LATERAL unnest(con.conkey) WITH ORDINALITY` + `ORDER BY ..., k.ord`**：复合主键或复合外键的列顺序是有语义的，`WITH ORDINALITY` 精确保留键列顺序，不至于把 `(tenant_id, id)` 颠倒。
3. **`defer conn.Close(context.Background())`**：关闭连接故意不用带 30s 超时的 `ctx`，防止上面查询刚超时 `ctx` 已取消时导致清理连接被跳过而泄露连接。

## 3.2 拨号防线：封死 SSRF 与 DNS Rebinding（`Guard.DialContext`）

`k.connect` 底层发出的每一次 TCP 建连都会经过 `connector.Guard`。为什么不能“先校验一下主机名不是 `127.0.0.1`，再把域名原样交给 `pgx` 去连”？因为攻击者可以把域名 TTL 设为 0 秒：第一次校验时返回公网 IP 通过检查，毫秒后真正 `Dial` 再做第二次 DNS 解析时却变成云厂商元数据地址 `169.254.169.254`（**DNS Rebinding**）！

解法非常彻底：**在自定义 `DialContext` 里先用 `g.Resolve` 解析并校验全部目标 IP，然后把域名彻底丢弃，直接拿校验通过的纯 IP 拨号**（本地实验环境通过配置开关显式放行回环地址，边界情况在同包 `TestGuard` 中复验，包括 NAT64/6to4 内嵌私有 IPv4 的递归拆包）。

在 `backend/connector/guard.go` 实现 `DialContext`：

<details>
<summary>connector/guard.go · (g Guard) DialContext（动手实现，固定提交）</summary>

<!-- implement: backend/connector/guard.go -->

```go
func (g Guard) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	addrs, err := g.Resolve(ctx, host)
	if err != nil {
		return nil, err
	}
	dialer := net.Dialer{Timeout: 10 * time.Second}
	var lastErr error
	for _, addr := range addrs {
		conn, err := dialer.DialContext(ctx, network, net.JoinHostPort(addr.String(), port))
		if err == nil {
			return conn, nil
		}
		lastErr = err
	}
	return nil, lastErr
}
```

</details>

**逐行看 `DialContext`：**
- **`g.Resolve(ctx, host)`**：一次性解析该域名对应的全部 A/AAAA 记录，并对每一个 IP 逐一调用 `g.permits(addr)`——哪怕多条记录里混进了一个内网 IP，也会整批拒绝。
- **`net.JoinHostPort(addr.String(), port)`**：直接向已校验的纯 IP 字面量发起 TCP 建连，跳过操作系统的第二次 DNS 解析，从根源消灭 TOCTOU 窗口；若某个多宿 IP 不可达则依次回退尝试下一个已验 IP。

## 3.3 沿“保存”进入凭证加密与 MySQL：`CreateConnector` 与 `Seal`

测试通过后，管理员点击“保存连接”。注意一个常被忽略的安全原则：**绝不信任浏览器说“我刚刚测试过了”**——恶意调用方完全可能在 `Test` 和 `Create` 之间偷偷改掉配置或主机地址。因此 `CreateConnector` 必须重新执行 `testSource`，然后按严格顺序：**分配新 ID → 以该 ID 作为 AAD 密封凭证 → 写入 MySQL → 读回持久化记录返回**。

在 `backend/api/connectors.go` 实现 `CreateConnector`：

<details>
<summary>api/connectors.go · (s *Service) CreateConnector（动手实现，本章实现）</summary>

<!-- stage: backend/api/connectors.go -->

```go
func (s *Service) CreateConnector(ctx context.Context, req *foundryv1.CreateConnectorRequest) (*foundryv1.ConnectorResponse, error) {
	catalog, keyring, err := s.connectors(req.GetWorkspaceId())
	if err != nil {
		return nil, err
	}
	name, err := connectorName(req.GetName())
	if err != nil {
		return nil, err
	}
	kind, src, _, err := sourceFromProto(catalog, req.GetConfig())
	if err != nil {
		return nil, err
	}
	settings, discovery, err := s.testSource(ctx, req.GetWorkspaceId(), kind, src)
	if err != nil {
		return nil, err
	}
	c := &foundrymodel.Connector{
		ID: id.New(), WorkspaceID: req.GetWorkspaceId(), Kind: kind.Name(), Name: name,
		Config: settings, SecretHint: kind.Hint(src.Secret),
	}
	if userID := actor(ctx).UserID; userID != "" {
		c.CreatedByUserID = &userID
	}
	c.SecretCiphertext, c.SecretKeyID, err = keyring.Seal([]byte(src.Secret), connector.SecretContext(c.ID))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "seal connector credential: %v", err)
	}
	if err := s.deps.DB.CreateConnector(ctx, c); err != nil {
		return nil, status.Errorf(codes.Internal, "create connector: %v", err)
	}
	stored, err := s.deps.DB.GetConnector(ctx, c.WorkspaceID, c.ID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "read created connector: %v", err)
	}
	return s.connectorResponse(ctx, stored, &discovery)
}
```

</details>

紧接着在 `backend/pkg/secretbox/secretbox.go` 实现 AES-256-GCM 密封函数 `Seal`：

<details>
<summary>pkg/secretbox/secretbox.go · (k *Keyring) Seal（动手实现，固定提交）</summary>

<!-- implement: backend/pkg/secretbox/secretbox.go -->

```go
func (k *Keyring) Seal(plaintext []byte, context string) (sealed []byte, keyID string, err error) {
	nonce := make([]byte, nonceBytes)
	if _, err := rand.Read(nonce); err != nil {
		return nil, "", fmt.Errorf("secretbox: nonce: %w", err)
	}
	aead := k.aeads[k.current]
	return aead.Seal(nonce, nonce, plaintext, associatedData(k.current, context)), k.current, nil
}
```

</details>

**逐行看 `CreateConnector` 与 `Seal`：**
1. **`c.ID = id.New()` 必须先于 `keyring.Seal` 生成**：因为 `connector.SecretContext(c.ID)` 要作为 GCM 的 **AAD（附加认证数据）** 参与认证标签计算！哪怕攻击者拥有数据库写权限，把租户 A 连接的 `secret_ciphertext` 原封不动复制到自己新建的连接 B 行上，解密时因为 `context` 里的连接 ID 不匹配，GCM 标签校验也会立刻失败（`ErrOpen`）——彻底防止跨连接/跨租户密文移植！
2. **`aead.Seal(nonce, nonce, plaintext, associatedData(k.current, context))`**：把 12 字节密码学随机 `nonce` 直接作为输出切片前缀，后面紧接密文与 16 字节认证标签；同时返回当前生效的 `k.current`（`SecretKeyID`），支持后续无停机轮换主密钥（老数据用旧 `keyID` 解，新数据用新 `current` 封）。
3. **对照 `cmd/foundry/run.go` 本章的装配变化**：从第 2 章的空 `run` 演进为 `openDB` → `local.Migrate` → 初始化单机所有者与首个工作区 → `newFront`，再把 `[]component{f}` 传给第 2 章写好的 `serve`，并把就绪探针换成 `db.PingContext`。本章只注册 PostgreSQL 驱动和已接通的 RPC，表结构已是完整生产表，保存下来的 `connectorId` 后续章节直接复用！

## 3.4 用 Acme 库测试、保存并重启验证

### 第一步：启动 MySQL 与 Acme PostgreSQL，初始化密钥并运行程序

在终端一按[运行约定](README.md)载入实验环境，启动数据库并运行你亲手编译的 `cmd/foundry`（PostgreSQL 自动灌入 `local/acme/acme.sql` 样例数据）：

```bash
db up -d --wait postgres mysql
build_foundry
"$LAB/foundry" init-secrets --dir "$LAB/secrets"
run_foundry
```

### 第二步：调用真实 REST 接口测试发现、加密落库并验证重启恢复

在终端二执行：

```bash
WS=$(foundry_api "$API/v1/workspaces" | jq -er '.workspaces[0].id')
F="$API/v1/workspaces/$WS/foundry"
printf '%s\n' "$F" > "$LAB/foundry-url"
cat > "$LAB/connection.json" <<'JSON'
{"name":"Acme Corp","config":{"postgres":{"host":"127.0.0.1","port":15432,"database":"acme","user":"acme_reader","password":"acme","disableTls":true}}}
JSON
jq 'del(.name)' "$LAB/connection.json" | foundry_api "$F/connectors:test" -d @- |
  jq '.discovery.tables[] | {name, primaryKey, foreignKeys}'
foundry_api "$F/connectors" -d @"$LAB/connection.json" | jq -er '.connector.id' > "$LAB/connector-id"
```

预期观察：
- `/connectors:test` 清晰列出 Acme 的 6 张表：`accounts`、`contacts`、`subscriptions`、`invoices`、`support_tickets`、`product_usage`，且即使使用的是只读账号 `acme_reader`，每张表的 `primaryKey` 和 `foreignKeys`（例如 `subscriptions.account_id → accounts.account_id`）也完整可见；
- `/connectors` 返回新的 `connector.id` 并已写入 `$LAB/connector-id`。

现在回到终端一按 `Ctrl+C` 停止 `run_foundry`，再用同一组数据库和密钥重新运行 `run_foundry`，然后在终端二用原来的 ID 查回配置并运行包内安全单测与源码校验：

```bash
foundry_api "$F/connectors/$(cat "$LAB/connector-id")" | jq '.connector | {id, kind, name, secretHint}'
go -C "$LEARN/backend" test -count=1 ./connector ./pkg/secretbox
step check 03 "$LEARN"
```

预期观察：
- 重启后仍能用同一个 `connector-id` 查回连接信息，且响应里只返回脱敏后的 `secretHint`，绝不回显明文密码；
- `./connector`（覆盖 `TestGuard` SSRF 与私有/NAT64 IP 拦截）与 `./pkg/secretbox`（覆盖密钥轮换与 AAD 防篡改）单测全绿；
- `step check 03 "$LEARN"` 匹配。

### 常见排障

| 现象 | 原因 | 排查方法 |
| --- | --- | --- |
| `primaryKey` 和 `foreignKeys` 全为空数组 | `Discover` 误查了 `information_schema`，对只读用户 `acme_reader` 隐藏了约束 | 确认主外键查询使用的是 `pg_catalog.pg_constraint` |
| `connectors:test` 报私网地址被拒绝 | 本地配置未开启允许回环地址，或 `foundry.env` 未在当前终端载入 | 确认两个终端都执行了 `. "$LAB/foundry.env"` |
| 重启后查连接报 `NotFound` | 重启前误删了 Docker MySQL 容器或换了工作区 URL | 保留运行中的 `db` 容器和 `$LAB/secrets` |

接下来保留运行中的数据库、密钥和 `$LAB/connector-id`，停止本章前台进程。

**新的症状出现了**：现在连接器已经持久化在 MySQL 里，也能准确告诉我们 Acme 库里有哪 6 张表和主外键，但它还一个业务行都没读出来——而且同步几百万行可能耗时几分钟，绝不能让 HTTP 请求傻等。第 4 章，我们引入**异步任务租约队列、后台 `sync-worker` 与首次不可变表快照发布**！

[上一章 · 启动入口、配置与可运行骨架](02-walking-skeleton.md)

[下一章 · 异步同步、任务租约与首次快照发布](04-sync-and-snapshots.md)
