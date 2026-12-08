# acclient

Thư viện Go dùng chung cho các service nội bộ Subiz.

## File trên CDN

Các helper trong `cdn.go` dùng gRPC tới `cdn-0.cdn:18288`; kết nối được khởi tạo một lần, độc lập với Cassandra. Địa chỉ này được cố định trong code. Upload byte đi trực tiếp lên R2 rồi gọi CDN hoàn tất file.

```go
import (
    acclient "github.com/subiz/acclient/v2"
    "github.com/subiz/header"
)
```

Các helper hiện có:

```go
func UploadFile(accountID string, req *header.UploadRequest, data []byte) (*header.File, error)
func ImportCDNFile(accountID, sourceURL string, req *header.UploadRequest) (*header.File, error)
func GetCDNFile(accountID, fileID string) (*header.File, error)
func ResizeImage(accountID, fileID string, maxWidth, maxHeight uint32, format string) (*header.File, error)
```

Helper tự tạo context: upload/import/resize có timeout 4 phút, PUT R2 có timeout 2 phút, `GetCDNFile` có timeout 30 giây. Helper không có vòng lặp retry. Upload/import clone request trước khi điền mặc định và không sửa input; request không được nil, ngoại trừ import nguồn rỗng trả ngay `&header.File{}, nil`. `Category` rỗng mặc định là `attachment`. `AccountId` và `Ctx.AccountId`, nếu được truyền, phải khớp account của lời gọi.

Service gọi phải kiểm tra quyền người dùng trước khi dùng helper. Nếu không có credential trong context, helper tạo credential nội bộ loại `subiz`, issuer `acclient`, scope `all`.

### Upload byte có sẵn

```go
file, err := acclient.UploadFile(accid, &header.UploadRequest{
    Name:        "photo.png",
    ContentType: "image/png",
}, imageBytes)
if err != nil {
    return err
}

// Lưu file.Id để lấy lại thông tin hoặc tạo ảnh resize khi cần.
fileID := file.Id
_ = fileID
```

Các tùy chọn dùng trực tiếp field của `header.UploadRequest`:

```go
file, err := acclient.UploadFile(accid, &header.UploadRequest{
    Name:               "report.pdf",
    Category:           "attachment",
    ContentType:        "application/pdf",
    ContentDisposition: "attachment",
    TtlSeconds:         7 * 24 * 60 * 60,
    Gentext:            true,
}, pdfBytes)
if err != nil {
    return err
}
_ = file
```

`UploadFile` giới hạn dữ liệu ở 25.000.000 byte, tự đặt `Size` theo dữ liệu và xóa `Sha256` trên bản sao request. `ContentType` rỗng mặc định là `application/octet-stream`. Tên file được chuẩn hóa ASCII, chỉ giữ chữ, số, dấu `-`, `.`, `_`; tên rỗng sau chuẩn hóa thành `untitled`. `ImportUrl` phải rỗng; để import hãy dùng `ImportCDNFile`.

`Gentext` yêu cầu trích xuất văn bản tài liệu trước khi trả kết quả. `MaxWidth` và `MaxHeight` là giới hạn ảnh đầu vào, không phải yêu cầu resize.

Lỗi sau khi tạo upload session có `upload_id` trong `log.AError.Attrs`. Nếu đã xác nhận PUT thành công, service có thể gọi RPC `FinishUpload` với cùng credential để thử hoàn tất lại mà không upload lại.

### Import URL

```go
file, err := acclient.ImportCDNFile(accid, "https://example.com/report.pdf", &header.UploadRequest{})
if err != nil {
    return err
}
_ = file
```

Có thể giới hạn dung lượng, MIME và thời gian tải:

```go
file, err := acclient.ImportCDNFile(accid, sourceURL, &header.UploadRequest{
    ImportMaxSize:    5_000_000,
    ImportTypePrefix: "image/",
    ImportTimeout:    30_000, // milliseconds
    MaxWidth:         1920,
    MaxHeight:        1080,
})
if err != nil {
    return err
}
_ = file
```

Tham số `sourceURL` ghi đè `uploadRequest.ImportUrl` trên bản sao request, không thay đổi đầu vào. Truyền `&header.UploadRequest{}` nếu dùng tùy chọn mặc định.

`ImportCDNFile` trim nguồn; nguồn rỗng trả `&header.File{}, nil` trước khi kiểm tra request/account. URL bị lồng dạng `https://vcdn.subiz-cdn.com/file/https://vcdn...` được bỏ lớp `/file/` bên ngoài như helper cũ.

Kết quả thành công được cache RAM tối đa 10.240 entry trong 10 phút và ghi bất đồng bộ vào `./.cache/fileurl-<md5>-<giờ>.json`. Đọc disk chỉ dùng bucket giờ hiện tại. Request tương đương helper cũ giữ nguyên cache key `account.typeHint.source` (kể cả việc không đưa extension vào key); request có thêm tùy chọn dùng key riêng theo toàn bộ request để không bỏ qua giới hạn dung lượng, MIME, kích thước, `Gentext` hoặc context. `Force > 0` bỏ qua cache và cập nhật lại kết quả. File trả về là bản sao để caller không sửa dữ liệu trong cache.

Cache hit trả ngay như trước, **không kiểm tra lại trạng thái account**. Cache miss gọi Account service qua gRPC `account-0.account:10283`; account không ở trạng thái `activated` hoặc không đọc được trả lỗi `EAccountLocked`. Bước này không khởi tạo Cassandra trong acclient.

HTTP(S), data URI và CDN file ID được chuyển cho RPC `CreateUpload`. File ID/đường dẫn legacy được resolve qua API metadata `GET /4.1/file/<source>?account-id=<account>` rồi truyền URL đã resolve cùng toàn bộ tùy chọn cho CDN. API này vẫn cần truy cập được khi import nguồn legacy. Việc tải nguồn, giải mã data URI và giới hạn import do service CDN xử lý. Helper đặt `R2Url = Url` như API cũ.

Để thay lời gọi typed cũ, dùng `ImportExtension` và `ImportTypeHint`:

```go
file, err := acclient.ImportCDNFile(accid, sourceURL, &header.UploadRequest{
    ImportExtension: "mp4",
    ImportTypeHint:  "video/mp4",
})
```

`ImportTypeHint` không phải bộ lọc MIME; CDN hiện xác định MIME từ nội dung. Dùng `ImportTypePrefix` khi cần kiểm tra loại file.

### Lấy thông tin file

```go
file, err := acclient.GetCDNFile(accid, fileID)
if err != nil {
    return err
}
// Dùng thông tin và URL do CDN trả về.
downloadURL := file.Url
_ = downloadURL
```

`GetCDNFile` gọi RPC `GetFile`, kiểm tra account và ID của kết quả rồi trả bản sao `header.File`. Helper không tự tạo hoặc làm mới URL ký; các field URL được trả theo response của CDN.

File ID dùng cho `GetCDNFile` và `ResizeImage` phải gồm 64 ký tự hex thường, có thể có tiền tố dạng `<scope>_` (scope bắt đầu bằng chữ thường, dài tối đa 32 ký tự, chỉ gồm chữ thường, số và dấu `-`). Không truyền URL thay cho file ID.

### Import HEIC và resize sang JPEG

```go
original, err := acclient.ImportCDNFile(accid, sourceURL, &header.UploadRequest{
    Category:         "attachment",
    ImportTypePrefix: "image/",
    ImportTimeout:    15000, // milliseconds cho việc tải nguồn
})
if err != nil {
    return err
}
image, err := acclient.ResizeImage(accid, original.Id, 1024, 1024, "jpeg")
if err != nil {
    return err
}
// image.Url là URL public của ảnh JPEG đã xử lý.
// image.Width và image.Height là kích thước thực, mỗi chiều <= 1024.
// File original không bị thay đổi.
_ = image
```

`ResizeImage` trả `(*header.File, error)` mô tả file ảnh dẫn xuất, gồm ID, MIME, kích thước thực và URL public. File nguồn phải thuộc account. `format` chỉ nhận `jpeg` hoặc `webp`. Mỗi chiều tối đa 4096 pixel; 0 là không giới hạn chiều đó, cả hai bằng 0 chỉ chuyển định dạng. Ảnh giữ tỷ lệ, không crop hoặc phóng lớn. Service CDN cần hỗ trợ RPC `CdnMgr.ResizeImage`.

Helper kiểm tra URL không rỗng, MIME đúng định dạng yêu cầu, kích thước dương và không vượt giới hạn đã truyền trước khi trả kết quả.

## Các helper file qua HTTP

`UploadFileUrl(accid, url)` gọi `ImportCDNFile(accid, url, &header.UploadRequest{})`, dùng chung xử lý URL, cache và kiểm tra account. Hàm `UploadTypedFileUrl` đã được xóa; caller cần chuyển sang `ImportCDNFile` với `ImportExtension` và `ImportTypeHint` như ví dụ trên.

`SummaryTextFile` gọi API summary qua HTTP. `HTMLContent2PDF` trả byte PDF; `HTML2PDF` nhận kết quả từ dịch vụ chuyển đổi rồi gọi `UploadFile` với category `other`.

## Audit log

`Audit(ev *header.AuditEvent)` ghi một sự kiện audit vào bảng Cassandra `audit.events` (khoá `((hour, account_id), id)`, TTL 30 ngày). Hàm không chặn: sự kiện vào hàng đợi trong bộ nhớ (tối đa 10.000), flush mỗi giây, ghi lỗi thì retry tối đa ~30 giây, hàng đợi đầy thì bỏ và ghi `log.Track("audit-dropped")`. Hàm tự điền `id` (timeuuid), `created`, `host`, `severity=info`, và `account_id=_none` nếu thiếu. `hour` là giờ GMT+0 lúc ghi (`yyyymmddhh`).

`ListAuditEvents(accountID, from, to)` đọc lại sự kiện trong Cassandra (30 ngày gần nhất); log cũ hơn nằm trong `subiz-audit/<account-id>/<YYMMDD>.dat` trên GCS.

Không bao giờ đưa mật khẩu, OTP, access token hay nội dung tin nhắn vào sự kiện.
