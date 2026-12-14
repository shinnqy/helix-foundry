# 第 6 章：文件源、非结构化文档与解析流水线

**上一章留下的问题**：关系数据库里的 `subscriptions` 表只存了 `ACC-1023`、`SUB-2028`、120 席和到期日，但销售最关心的“续约提前几天书面通知”写在 Brightmoor 的 PDF 订单合同里，客户想减到 80 席的诉求写在 Markdown 电话纪要里。要接入非结构化文档，我们立刻撞上三个工程难题：
1. **不能让大文件把 API 内存撑爆**：几十 MB 的 PDF 如果走 gRPC/HTTP 经由后端中转写 S3，并发一高后端就会 OOM；
2. **不能信任客户端声明的文件大小和哈希**：浏览器拿到直传地址后，可能传坏文件、传空文件，甚至根本没传完就调完结接口；
3. **PDF 解析既要防乱码又要防卡死**：不能用 CGO 拖累跨平台构建，遇到无文本层的扫描件要明确识别而不是存空文本，遇到病态损坏 PDF 还要能在超时瞬间强杀解析实例！

## 由外往里改：本章在全局中的位置

本章围绕“三段式直传 + 后台 `foundry-document-worker` 解析”展开：

```text
1. 申报元数据: POST /documents       ─► api.Service.CreateFoundryDocument ─► MySQL(pending) + 签出 S3 Presigned PUT URL
2. 浏览器直传: PUT <Presigned URL>   ─► 直接把 PDF 字节写入对象存储 S3（不经过后端内存！）
3. 核验完结:   POST /documents/{id}:complete ─► completeFoundryDocumentUpload
                                                   ├─► Documents.Verify（核对 S3 真实字节数 + SHA-256）
                                                   └─► MySQL(uploaded) + 入队文档解析任务
                                                                              │
                                                                              ▼
foundry-document-worker ─► Task.read() ─► 按 MediaType 分发 ─► Tables（CSV/Parquet）| PDFs.Text（WASM PDFium，\f 分页）
```

## 本章任务卡

| 维度 | 说明 |
| --- | --- |
| **要解决什么** | 建立安全可靠的三段式文档直传校验流程，并用纯 Go + WebAssembly 沙箱（无 CGO）把 PDF 合同精准提取为保留页边界的 UTF-8 文本 |
| **要实现什么** | 动手实现 4 个函数（均为固定提交）：`api.Service.CreateFoundryDocument`、`api.Service.completeFoundryDocumentUpload`、`foundry-document-worker.Task.read`、`document/read.PDFs.Text` |
| **要调用什么** | S3 Presigned PUT 与 `document.Store.Verify`、`go-pdfium` + `wazero`（WASM 沙箱内的 PDFium）、`document/read.Tables`（表格文件流式推断） |
| **为什么这样做** | ① 三段式直传把大文件流量卸载到对象存储，服务端在 `:complete` 时校验 SHA-256 守住完整性；② WASM 沙箱版 PDFium 无文件系统权限、内存硬封顶且可被 `context.AfterFunc` 强杀；③ 绕开高层 `GetPageText` 直接调用 `FPDFText_GetText` 整页解码 UTF-16，避免 Emoji 和生僻汉字碎成 `U+FFFD` |

在同一个学习目录执行准备命令，查看本章需要动手填写的位置：

```bash
step support 06 "$LEARN"
step files 06
```

## 6.1 为什么上传要经过三次请求：`CreateFoundryDocument` 与 `completeFoundryDocumentUpload`

顺着 `CreateFoundryDocument → createFoundryDocument` 走：
1. **第一步（申报）**：客户端提交 `setId`、文件名、媒体类型、声明字节数和 SHA-256，服务端落一条待上传记录，签出一个带精确 headers 的限时 Presigned PUT URL（重复带同一 `clientToken` 会幂等返回上次记录；且一个文档集可被多个本体共享引用）；
2. **第二步（直传）**：客户端直接把原件字节 `PUT` 到对象存储；
3. **第三步（核验完结）**：客户端调用 `:complete`，服务端亲自去对象存储校验真实字节数与 SHA-256 是否与第一步声明一致，核对无误后才原子改状态并扇出后台解析任务。

在 `backend/api/documents.go` 实现 `CreateFoundryDocument` 与 `completeFoundryDocumentUpload`：

<details>
<summary>api/documents.go · (s *Service) CreateFoundryDocument（动手实现，固定提交）</summary>

<!-- implement: backend/api/documents.go -->

```go
func (s *Service) CreateFoundryDocument(ctx context.Context, req *foundryv1.CreateFoundryDocumentRequest) (*foundryv1.CreateFoundryDocumentResponse, error) {
	out, err := s.createFoundryDocument(ctx, "", req)
	if err != nil {
		return nil, err
	}
	return &foundryv1.CreateFoundryDocumentResponse{Document: out.GetDocument(), Upload: out.GetUpload(), Existing: out.GetExisting()}, nil
}
```

</details>
<details>
<summary>api/documents.go · (s *Service) completeFoundryDocumentUpload（动手实现，固定提交）</summary>

<!-- implement: backend/api/documents.go -->

```go
func (s *Service) completeFoundryDocumentUpload(ctx context.Context, ontologyID string, req *foundryv1.CompleteFoundryDocumentUploadRequest) (*foundryv1.FoundryDocumentReadsResponse, error) {
	if _, err := s.foundryDocumentsWorkspace(ctx, req.GetWorkspaceId(), ontologyID); err != nil {
		return nil, err
	}
	doc, err := s.foundryDocument(ctx, req.GetWorkspaceId(), req.GetId())
	if err != nil {
		return nil, err
	}
	switch doc.Status {
	case foundrymodel.FoundryDocumentUploaded:
		return &foundryv1.FoundryDocumentReadsResponse{Document: foundryDocumentProto(doc, nil)}, nil
	case foundrymodel.FoundryDocumentDeleted:
		return nil, status.Error(codes.FailedPrecondition, "the document is deleted")
	}
	if s.deps.Documents == nil {
		return nil, status.Error(codes.Unavailable, "documents are not available here")
	}
	if err := s.requireAI(ctx, doc.WorkspaceID); err != nil {
		return nil, err
	}
	err = s.deps.Documents.Verify(ctx, doc.S3Key, document.Declared{Size: doc.SizeBytes, MediaType: doc.MediaType, SHA256: doc.SHA256})
	switch {
	case errors.Is(err, document.ErrMissing):
		return nil, status.Error(codes.FailedPrecondition, "upload the document's bytes to its URL first")
	case errors.Is(err, document.ErrMismatch):
		return nil, status.Errorf(codes.FailedPrecondition, "the uploaded bytes are not the declared ones (%v); upload them again", err)
	case err != nil:
		log.From(ctx).Warn("verify document upload failed", "document", doc.ID, "err", err)
		return nil, status.Error(codes.Unavailable, "the upload could not be checked; try again")
	}
	completed, reads, err := s.deps.DB.CompleteFoundryDocumentUpload(ctx, doc.WorkspaceID, doc.ID, s.foundryFanOut(ctx, doc.WorkspaceID))
	if errors.Is(err, foundrystore.ErrNotFound) {
		// Completed or deleted concurrently; report where it is now.
		completed, err = s.deps.DB.GetFoundryDocument(ctx, doc.WorkspaceID, doc.ID)
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "complete document upload: %v", err)
	}
	return &foundryv1.FoundryDocumentReadsResponse{Document: foundryDocumentProto(completed, nil), Reads: foundryReadsProto(reads)}, nil
}
```

</details>

**逐行看 `completeFoundryDocumentUpload`：**
1. **幂等早退（`FoundryDocumentUploaded`）**：如果前端因为网络抖动把 `:complete` 调了两次，第二次看到状态已为 `uploaded` 直接返回成功，不重复做昂贵的 S3 校验。
2. **`s.requireAI(ctx, doc.WorkspaceID)` 前置门禁**：如果当前环境刻意配置了 `provider=none`（无 AI 模型提供方），在这里就会明确返回 `FOUNDRY_AI_NOT_CONFIGURED`，绝不让文档悄悄入队后才在后台抽取阶段死循环报错。
3. **三类校验错误精准区分语义**：对象根本没传（`ErrMissing` → `FailedPrecondition`）、字节数或 SHA-256 货不对板（`ErrMismatch` → `FailedPrecondition` 要求重传）、S3 临时网络抖动（`Unavailable` 提示重试）；若数据库更新瞬间发生并发竞争（`ErrNotFound`），重新 `GetFoundryDocument` 返回最新状态。

## 6.2 谁有资格解析这份文件：`Task.read` 与 WASM `PDFs.Text`

文件核验完结后，`workers/foundry-document-worker/task.go` 里的 `Task.Start` 沿着第 4 章同样的租约节拍认领读取任务。`process` 调用 `t.read` 按媒体类型（`doc.MediaType.ReadKind()`）分发给对应解析器：
- **`Tables`**：处理 CSV/TSV/JSON/Parquet 表格文件，靠字节预算防解压缩炸弹并推断列类型；
- **`PDFs`**：在 `wazero` WebAssembly 沙箱内运行 PDFium，提取已有文本层并用换页符 `\f` 精准保留页边界（Markdown 和 MDX 另有各自的文本与等长脱壳处理路径）。

先在 `backend/workers/foundry-document-worker/task.go` 实现 `read`：

<details>
<summary>workers/foundry-document-worker/task.go · (t *Task) read（动手实现，固定提交）</summary>

<!-- implement: backend/workers/foundry-document-worker/task.go -->

```go
func (t *Task) read(ctx context.Context, doc *model.FoundryDocument) (model.FoundryFileReadOutcome, error) {
	reader, ok := t.readers[doc.MediaType.ReadKind()]
	if !ok {
		return nil, errors.New("foundry-document-worker: no reader for " + string(doc.MediaType))
	}
	return reader.Read(ctx, doc)
}
```

</details>

再在 `backend/document/read/pdf.go` 实现 `PDFs.Text`：

<details>
<summary>document/read/pdf.go · (p *PDFs) Text（动手实现，固定提交）</summary>

<!-- implement: backend/document/read/pdf.go -->

```go
func (p *PDFs) Text(ctx context.Context, data []byte) (text string, pages int, bad *model.FoundryFileUnreadable, err error) {
	// The pool hands out an idle instance whatever ctx, and AfterFunc kills
	// it in a goroutine of its own, which a short read can outrun: an ended
	// ctx starts no PDFium at all.
	if err := ctx.Err(); err != nil {
		return "", 0, nil, err
	}
	instance, err := p.PDFium.instance(ctx)
	if err != nil {
		return "", 0, nil, err
	}
	// Killing the instance interrupts PDFium mid-call; closing it otherwise
	// throws it away all the same, since instances are never reused.
	stop := context.AfterFunc(ctx, func() { _ = instance.Kill() })
	defer func() {
		if stop() {
			_ = instance.Close() // best-effort: the instance is dropped either way
		}
	}()
	fail := func(code model.FoundryFileReadErrorCode, format string, args ...any) (string, int, *model.FoundryFileUnreadable, error) {
		if ctx.Err() != nil {
			return "", 0, nil, ctx.Err()
		}
		bad := unreadable(code, format, args...)
		return "", 0, &bad, nil
	}
	opened, err := instance.OpenDocument(&requests.OpenDocument{File: &data})
	switch {
	case errors.Is(err, pdfiumerrors.ErrPassword), errors.Is(err, pdfiumerrors.ErrSecurity):
		return fail(model.FoundryFileReadUnsupported, "the PDF is encrypted; upload it without a password")
	case err != nil:
		return fail(model.FoundryFileReadUnsupported, "the file is damaged or is not a PDF")
	}
	count, err := instance.FPDF_GetPageCount(&requests.FPDF_GetPageCount{Document: opened.Document})
	switch {
	case err != nil:
		return fail(model.FoundryFileReadUnsupported, "the PDF's pages could not be read; it may be damaged")
	case count.PageCount == 0:
		return fail(model.FoundryFileReadUnsupported, "the PDF has no pages")
	case count.PageCount > p.Limits.MaxPages:
		return fail(model.FoundryFileReadTooLarge, "the PDF has %d pages; Helix reads PDFs of up to %d", count.PageCount, p.Limits.MaxPages)
	}
	// A page's text is read whole with FPDFText_GetText, which decodes
	// UTF-16: go-pdfium's GetPageText reads it a code unit at a time, so a
	// character outside the BMP (an emoji, rarer CJK) would come out as two
	// U+FFFD.
	pageText := func(i int) (string, error) {
		textPage, err := instance.FPDFText_LoadPage(&requests.FPDFText_LoadPage{
			Page: requests.Page{ByIndex: &requests.PageByIndex{Document: opened.Document, Index: i}}})
		if err != nil {
			return "", err
		}
		defer func() { _, _ = instance.FPDFText_ClosePage(&requests.FPDFText_ClosePage{TextPage: textPage.TextPage}) }()
		chars, err := instance.FPDFText_CountChars(&requests.FPDFText_CountChars{TextPage: textPage.TextPage})
		if err != nil {
			return "", err
		}
		text, err := instance.FPDFText_GetText(&requests.FPDFText_GetText{TextPage: textPage.TextPage, Count: chars.Count})
		if err != nil {
			return "", err
		}
		return text.Text, nil
	}
	var out strings.Builder
	hasText := false
	for i := range count.PageCount {
		page, err := pageText(i)
		if err != nil {
			return fail(model.FoundryFileReadUnsupported, "page %d of the PDF could not be read: it is damaged or too complex", i+1)
		}
		if i > 0 {
			out.WriteByte('\f')
		}
		normalized := normalizePage(page)
		hasText = hasText || normalized != ""
		out.WriteString(normalized)
		if int64(out.Len()) > p.Limits.MaxTextBytes {
			return fail(model.FoundryFileReadTooLarge, "the PDF's text is more than %d KiB, which is as much of a document as Helix reads",
				p.Limits.MaxTextBytes>>10)
		}
	}
	if !hasText {
		return fail(model.FoundryFileReadUnsupported, ScannedPDF)
	}
	return out.String(), count.PageCount, nil, nil
}
```

</details>

**逐行看 `PDFs.Text`（四个教科书级真实生产细节）：**
1. **入口先判 `ctx.Err()` + `stop := context.AfterFunc(ctx, func() { _ = instance.Kill() })`**：`AfterFunc` 是在独立 goroutine 异步强杀的；如果 `ctx` 在调用前就已经过期，必须在入口立刻挡住，绝不白白启动一个 WASM 实例；一旦解析途中超时，`instance.Kill()` 直接中断 WASM 虚拟机，且 `fail()` 内部再次检查 `ctx.Err()`，防止把超时误判成“PDF 文件损坏”。
2. **为什么不调现成的 `GetPageText`，而自己调 `FPDFText_LoadPage` → `CountChars` → `GetText`？** 看注释就知道血泪史：`go-pdfium` 高层封装 `GetPageText` 按单个 UTF-16 码元逐个读取，遇到超出基本多文种平面的字符（Emoji、罕见汉字代理对）全部碎成两个 `U+FFFD` 乱码！整页一次调 `FPDFText_GetText` 才能正确解码 UTF-16 代理对！
3. **`out.WriteByte('\f')` 保留精确页边界**：用标准换页符（`0x0c`）拼接各页文本，后续前端高亮引文就能精确反算每条证据落在合同的第几页；同时逐页检查 `MaxTextBytes` 上限防内存暴涨。
4. **`if !hasText { return fail(..., ScannedPDF) }`**：所有页都提不出任何有效文本时，明确归类为无文本层的扫描件，而不是悄悄存一份空文本浪费下游抽取。

## 6.3 验收：解析真实 Brightmoor 订单合同 + 三段式上传

### 第一步：用你刚写的 WASM PDFium 读取真实样例合同，并跑完文档包单测

学习仓库的 `backend/sample/acme/` 里自带真实的 Brightmoor 订单合同 PDF。运行以下测试验证两件事：一是 `PDFs.Text` 能准确把第 1 页的“至少提前 30 天书面通知”提取出来（同时能与同页的“账单逾期 30 天”条款区分开），二是 RPC 与 document worker 的完整状态机全部通过：

```bash
export ACME_PDF="$LEARN/backend/sample/acme/Brightmoor Facilities order form.pdf"
go -C "$LEARN/backend" test -count=1 -v "$LAB/contract_test.go"
go -C "$LEARN/backend" test -count=1 ./api -run '^TestFoundryDocumentRPCs$'
go -C "$LEARN/backend" test -count=1 ./workers/foundry-document-worker ./document/read -run 'Test(DocumentReads|PDFText|Tables)$'
```

### 第二步：重启 `cmd/foundry`，创建文档集并走通真实三段式直传

在终端一执行 `build_foundry` 和 `run_foundry`，然后在操作终端执行：

```bash
F=$(cat "$LAB/foundry-url")
SET=$(foundry_api "$F/document-sets" -d '{"name":"Acme Corp sample"}' | jq -er '.set.id')
printf '%s\n' "$SET" > "$LAB/set-id"
export ACME_PDF="$LEARN/backend/sample/acme/Brightmoor Facilities order form.pdf"
python3 "$LAB/upload.py" "$F" "$SET" "$ACME_PDF"
```

`$LAB/upload.py` 只是一个纯 HTTP 客户端：它先调用 `POST /documents` 拿到文档 ID 和限时 PUT 地址，再严格按返回的 `upload.method` 与 `upload.headers` 把 PDF 字节直传进对象存储 S3，最后调用 `:complete`。因为我们的实验环境刻意设置了 `provider=none`（不连模型），正式 `:complete` 会按预期返回 `FOUNDRY_AI_NOT_CONFIGURED`，文档保持待完成状态（上面第一步的包内测试已独立验证完结后 worker 的解析闭环）。接着核对文档记录与本章源码：

```bash
foundry_api "$F/documents/$(cat "$LAB/document-id")" | jq '.document | {id,name,status,setId}'
step check 06 "$LEARN"
```

预期观察：
- `contract_test.go` 打印从 Brightmoor 合同第 1 页提取出的通知期原文；
- `GET /documents/{id}` 返回已落库的文档 ID、文件名与所属 `setId`；
- `step check 06 "$LEARN"` 匹配。
> **说明**：下一章的 Acme 样例本体生成只需要第 5 章已同步的 6 张表和这个 `$LAB/set-id`（注意：此阶段尚未完成合同抽取，草案本身并不代表这份未完成的合同已入图）。

### 常见排障

| 现象 | 原因 | 排查方法 |
| --- | --- | --- |
| `contract_test.go` 首次运行耗时 1–2 秒 | `wazero` 首次编译内置 PDFium WASM 模块（编译后进程内复用） | 正常现象，二次调用会降到几十毫秒 |
| `upload.py` 在 PUT 步骤报连接被拒绝 | 对象存储容器未运行或地址不匹配 | 确认 `db ps` 中 `storage` 健康运行 |
| `:complete` 没有拦截 `provider=none` | `completeFoundryDocumentUpload` 漏调 `s.requireAI(ctx, doc.WorkspaceID)` | 检查 `api/documents.go` |

**新的症状出现了**：现在我们手里已经同时握有“6 张已同步的 Acme 关系表快照”和“存着 Brightmoor 合同的文档集”，但它们依然是各自孤立的物理表名、列名和 PDF 文件——系统还不知道 `subscriptions.account_id` 指向的就是 `accounts` 表里的 `Account`，也不知道合同里的“提前 30 天通知”应该挂在哪个实体上。第 7 章，我们进入 **Ontology 建模、Ontology Agent 多轮协同与不可变版本管理**！

[上一章 · 跨表一致性、快照复用与增量差分](05-incremental-sync.md)

[下一章 · Ontology 建模、Agent 协同与版本管理](07-ontology-modeling.md)
