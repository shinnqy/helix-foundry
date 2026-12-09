# 第 3 章：多源数据接入与 PostgreSQL 连接器

管理员拿到了 Acme 的 PostgreSQL 账号，先在页面点“测试连接”。她想看库里有哪些表，再决定是否保存。本章结束时，进程重启后仍能用同一个 ID 查回这条连接。

在同一个学习目录执行 `step support 03 "$LEARN"`，用 `step files 03` 查看编辑位置。

## 3.1 先读调用方发出的两次请求

在 [data-api.ts](../src/web/areas/data/data-api.ts) 找 `/connectors:test` 和 `/connectors`。前者 POST 配置，返回发现的表；后者 POST 名字和配置，返回连接器。打开 [Foundry REST 契约](../contract/foundry.swagger.json) 可以看到它们都在 `/v1/workspaces/{workspaceId}/foundry` 下。学习工程复用生成的 gRPC 服务和 REST gateway；启动时 `newFront` 把目录和 Foundry 服务注册进去。

```text
测试 → Service.TestConnector → sourceFromProto → testSource → postgresKind.Discover
保存 → Service.CreateConnector → testSource → SecretContext(id) → Seal → DB.CreateConnector
```

## 3.2 沿“测试连接”进入 PostgreSQL

写 `TestConnector` 时先解决两个问题：请求中的 `postgres` 配置由哪个驱动接手？驱动返回的发现结果怎样交回页面？`sourceFromProto` 从目录里取出实现并整理配置。`testSource` 要求该连接器可用，然后让驱动准备配置并执行 `Discover`。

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

跟进 `Discover`，读到表名时再问“怎样告诉读者两张表可以关联”。驱动把列、主键和外键装进表描述，所以后面的建模不必从列名猜 `subscriptions.account_id` 的含义。第一次连接只发现结构，表中的 120 个席位还没有被复制。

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

驱动拨号会使用 `Guard`。主机名解析后，检查的是将要拨号的地址；本地安装由配置显式允许访问实验库的回环地址。在 `connector/guard.go` 从 `DialContext` 读到 `permits`。同一套策略也约束实际连接，边界情况在该包的 `TestGuard` 中复验。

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

## 3.3 沿“保存”进入密钥和 MySQL

保存会重新发现数据源。即使浏览器已经测试过，请求里的配置仍可能变化。读 `CreateConnector` 的顺序：生成 ID，用这个 ID 构造附加认证数据，密封凭证，再写入 MySQL。`secretHint` 是显示用的提示。相同的密码用于两个连接器时，另一个连接器的身份无法打开这份密文。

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

在 `cmd/foundry/run.go` 对照上一章的装配：`openDB` → `local.Migrate` → 建立所有者与首个工作区 → `newFront`。`serve` 接收 `[]component{f}`，就绪检查改用 `db.PingContext`。本阶段的目录和 RPC 只提供 PostgreSQL 接入所需的能力，旧连接保存在后续章节继续使用的生产表中。

## 3.4 用 Acme 库测试、保存、重启

终端一按[运行约定](README.md)载入实验环境，然后启动两个数据库，编译当前章的程序。数据库使用的样本是学习仓库里的 `local/acme/acme.sql`。

```bash
db up -d --wait postgres mysql
build_foundry
"$LAB/foundry" init-secrets --dir "$LAB/secrets"
run_foundry
```

终端二载入同一环境。以下 HTTP 调用直接使用学习仓库的后端，可以原样重复“测试连接”。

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

应看到 `accounts`、`contacts`、`subscriptions`、`invoices`、`support_tickets` 和 `product_usage`。停止 `run_foundry`，用同一组数据库和密钥重新运行。在另一终端用原 ID 取回配置。

```bash
foundry_api "$F/connectors/$(cat "$LAB/connector-id")" | jq '.connector | {id, kind, name, secretHint}'
go -C "$LEARN/backend" test -count=1 ./connector ./pkg/secretbox
step check 03 "$LEARN"
```

接下来保留数据库、密钥和 `connector-id`，停止本章进程。第一张表已经可见，下一章再把里面的行读出来。

[上一章 · 启动入口、配置与可运行骨架](02-walking-skeleton.md)

[下一章 · 异步同步、任务租约与首次快照发布](04-sync-and-snapshots.md)
