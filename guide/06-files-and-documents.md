# 第 6 章：文件源、非结构化文档与解析流水线

给 `ACC-1023` 找到相关订单合同，才能解释一次续约的通知期。源库连接器会读行，合同则先要保留原文件、文件身份和所归属的文档集。这章从上传按钮的请求开始。

在同一个学习目录执行 `step support 06 "$LEARN"`，用 `step files 06` 查看编辑位置。

## 6.1 为什么上传要经过三次请求

沿 `CreateFoundryDocument → createFoundryDocument` 走。客户端申报 `setId`、文件名、媒体类型、字节数和 SHA-256。Foundry 写入等待上传的记录，签出限时 PUT 地址。浏览器拿指定的 headers 把字节直接送入对象存储，最后调用 `CompleteFoundryDocumentUpload`。服务端核对声明与存储对象，再改变状态。同一客户端令牌可识别上一次创建的记录；同一个文档集可以供多个本体引用。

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

## 6.2 谁有资格解析这份文件

在 `workers/foundry-document-worker/task.go`，`Task.Start` 启动领取循环。`process` 持有有期限的读取任务，按媒体类型找到 `read.Reader`，把结果或失败原因交还给 store。对照两个读者：`Tables` 对 CSV 推断列、限制读取量，输出行；`PDFs` 用 PDFium 从已有文本层取文字，用换页符保留页边界。扫描件的“没有文本层”、一次超时、正常得到两页文本，会触发不同的后续处理。Markdown 和 MDX 文档还有各自的文本处理路径。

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

文件解析可以单独验证。产物的 `backend/sample/acme` 里有真实的示例合同，下面用本章实现的读取器打开它。第一页有明确的“至少 30 天”条款；同页另有账单逾期 30 天的条款，两者要分别辨认。

```bash
export ACME_PDF="$LEARN/backend/sample/acme/Brightmoor Facilities order form.pdf"
go -C "$LEARN/backend" test -count=1 -v "$LAB/contract_test.go"
go -C "$LEARN/backend" test -count=1 ./api -run '^TestFoundryDocumentRPCs$'
go -C "$LEARN/backend" test -count=1 ./workers/foundry-document-worker ./document/read -run 'Test(DocumentReads|PDFText|Tables)$'
```

## 6.3 创建文档集，发送合同原件

用 `build_foundry`、`run_foundry` 重新启动后，在操作终端执行：

```bash
F=$(cat "$LAB/foundry-url")
SET=$(foundry_api "$F/document-sets" -d '{"name":"Acme Corp sample"}' | jq -er '.set.id')
printf '%s\n' "$SET" > "$LAB/set-id"
export ACME_PDF="$LEARN/backend/sample/acme/Brightmoor Facilities order form.pdf"
python3 "$LAB/upload.py" "$F" "$SET" "$ACME_PDF"
```

脚本只作为 HTTP 客户端。它输出文档 ID，再按产品返回的 `upload.method` 和 `upload.headers` 发送字节。实验配置 `provider=none` 时，正式 `:complete` 会返回 `FOUNDRY_AI_NOT_CONFIGURED`，文件仍待完成。可以用文档 GET 核对状态。上面的包测试独立验证完成后 worker 的解析流程。下一章 Acme 样例生成只需要已同步的六张表和这个文档集 ID；此时的草案不能证明某份未完成的合同已经抽取入图。

```bash
foundry_api "$F/documents/$(cat "$LAB/document-id")" | jq '.document | {id,name,status,setId}'
step check 06 "$LEARN"
```

[上一章 · 跨表一致性、快照复用与增量差分](05-incremental-sync.md)

[下一章 · Ontology 建模、Agent 协同与版本管理](07-ontology-modeling.md)
