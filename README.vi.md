<p align="center"><img src="assets/corgi.svg" width="108" alt="TinyCorgi"></p>
<h1 align="center">TinyCorgi</h1>
<p align="center"><strong>Chạy nhiều AI agent trên cùng một máy mà không phải canh từng lượt build.</strong></p>
<p align="center"><a href="README.md">English</a> · <b>Tiếng Việt</b> &nbsp; · &nbsp; <a href="#chạy-thử">Chạy thử</a> &nbsp; · &nbsp; <a href="#benchmark">Benchmark</a> &nbsp; · &nbsp; <a href="#kết-nối-trợ-lý-lập-trình">Kết nối agent</a></p>

Bạn đặt `-j 2` để vẫn có thể làm việc trong lúc máy đang build. Rồi ba agent cùng chạy lệnh đó ở ba worktree khác nhau. **Mỗi lệnh giới hạn hai worker, nhưng cả máy có thể phải chạy tới sáu worker cùng lúc.** Khi RAM cạn và máy bắt đầu dùng swap, ngay cả việc gõ code cũng có thể bị giật.

**TinyCorgi điều phối các lệnh build và test ngay trên máy của bạn.** Các terminal và agent dùng chung một ngân sách RAM. Khi đủ chỗ, nhiều tác vụ chạy song song. Khi thiếu tài nguyên, TinyCorgi đưa tác vụ vào hàng đợi và cho bạn biết nó đang chờ điều gì.

![TinyCorgi hiển thị bốn tác vụ đang chạy và một tác vụ đang chờ khóa](assets/tinycorgi-top.gif)

*Vì sao `opencode/ui` vẫn chờ dù còn RAM?* Mở **Locks**, bạn sẽ thấy `codex/ui` đang giữ khóa `cargo:ui`. Các tác vụ khác vẫn chạy. [Xem ảnh tĩnh](assets/tinycorgi-top.png) hoặc thử `tinycorgi top --demo`.

## Khi nào bạn cần TinyCorgi?

| Vấn đề bạn gặp | TinyCorgi giúp gì? |
| --- | --- |
| Máy bắt đầu dùng swap mỗi khi nhiều lượt build chạy trùng nhau. | Ngoài RAM còn trống, TinyCorgi tính cả phần bộ nhớ mà tác vụ đang chạy đã đặt trước nhưng chưa dùng. Nhờ vậy, máy còn dư địa cho những bước ngốn RAM về cuối như liên kết mã. |
| Bạn cần test nhanh một thay đổi trong khi agent đang chờ build bản release. | Đặt `interactive` cho lệnh test và `background` cho lệnh build. Khi cả hai cùng chờ, lệnh test được ưu tiên xét chạy. |
| Hai bộ test ghi đè dữ liệu mẫu của nhau. | Thêm `--lock repo:fixtures` vào cả hai lệnh trong cùng repo. Hai bộ test sẽ lần lượt dùng tài nguyên chung, còn việc khác vẫn có thể chạy song song. |
| Agent báo lệnh thất bại, bạn chưa rõ có phải do thiếu RAM. | `tinycorgi explain JOB_ID` hiển thị dữ liệu đã ghi nhận. Khi nghi ngờ thiếu RAM, bạn có thể đối chiếu mức sử dụng cao nhất với các lần chạy trước và tình trạng bộ nhớ của máy. |

### Vì sao cần điều phối chung?

Giới hạn worker chỉ có hiệu lực với từng lệnh. Nếu buộc mọi lệnh chạy lần lượt, ngay cả những tác vụ nhỏ cũng phải chờ nhau. TinyCorgi có thể cho nhiều tác vụ chạy cùng lúc và đề xuất số worker cho các công cụ được hỗ trợ. TinyCorgi giữ nguyên cờ bạn đặt như `-j 2`. Công cụ con kế thừa quyền chạy (lease) hợp lệ sẽ dùng chung lease với lệnh cha.

Daemon quyết định **khi nào** tác vụ có thể bắt đầu. CLI khởi chạy lệnh ngay trong thư mục làm việc hiện tại, giữ nguyên terminal, cách dùng Ctrl+C và mã thoát. TinyCorgi chỉ điều phối những lệnh được đưa qua nó.

## Chạy thử

Cài từ mã nguồn với Rust 1.95 trở lên. Đảm bảo thư mục chứa các chương trình do Cargo cài đặt đã có trong `PATH`.

```sh
git clone https://github.com/BrianNguyen29/tiny-corgi.git
cd tiny-corgi
cargo install --path crates/tinycorgi --locked
tinycorgi top --demo
```

Bản demo dùng dữ liệu mẫu và không cần khởi động daemon. Nhấn `q` để thoát.

**Thử ngay trên dự án của bạn.** Trong một dự án Rust, thêm `tinycorgi run --` trước lệnh bạn vẫn dùng.

```sh
tinycorgi run -- cargo test -j 2
```

Mở `tinycorgi top` trong terminal thứ hai. Nhấn `Tab` để chuyển màn hình, `/` để tìm kiếm, `Enter` để xem chi tiết và `?` để mở trợ giúp. Mặc định bạn chỉ có thể xem. Dùng `tinycorgi top --control` để hủy tác vụ thuộc phiên của mình sau khi xác nhận.

<details>
<summary>Ưu tiên lệnh test của bạn khi agent chờ build</summary>

Chạy hai lệnh ở hai terminal riêng. Mức ưu tiên chỉ ảnh hưởng đến hàng đợi. Lượt build đã bắt đầu sẽ tiếp tục chạy.

```sh
tinycorgi run --priority background -- cargo build --release
tinycorgi run --priority interactive -- cargo test --lib
```

</details>

<details>
<summary>Chạy trên máy ít RAM hoặc yêu cầu mọi lệnh phải có lease</summary>

```sh
tinycorgi doctor --readiness
tinycorgi preset --mode safe
tinycorgi run --max-workers 1 -- cargo test
```

`preset` chỉ in cấu hình gợi ý. Cờ số worker bạn truyền trực tiếp cho công cụ được ưu tiên hơn `--max-workers`.

Nếu không kết nối được với daemon, mặc định CLI cảnh báo rồi chạy lệnh ngoài sự quản lý của TinyCorgi. Để bắt buộc có lease, đặt `on_daemon_unavailable = "fail"` trong mục `[policy]` của cấu hình máy.

</details>

## Benchmark

**TinyCorgi mất bao lâu để quyết định cho một lệnh chạy?** Trong sáu nhóm tác vụ ngắn, thời gian ra quyết định ở phân vị 95 (p95) dao động từ **184 đến 190 µs**. [Lần đo bản release Linux x86-64 tại `418ea8c`](https://github.com/BrianNguyen29/tiny-corgi/actions/runs/51522932323) cũng so sánh độ trễ khi bật và tắt TUI, có đảo thứ tự và có lượt đối chứng.

| Thứ tự mở TUI | p95 tác vụ, nhóm đầu | p95 tác vụ, nhóm sau | p95 xét cấp quyền chạy, đầu → sau |
| --- | ---: | ---: | ---: |
| Tắt → Tắt | 94 ms | 94 ms | 184 → 188 µs |
| Tắt → Bật | 92 ms | 91 ms | 186 → 190 µs |
| Bật → Tắt | 95 ms | 92 ms | 188 → 184 µs |

Mỗi hàng gồm hai nhóm, mỗi nhóm chạy 30 lệnh Python qua TinyCorgi. Mỗi lệnh ngủ 50 ms. Cột cuối đo riêng thời gian xét cấp quyền chạy. Phép đo này cho biết chi phí khi mở TUI với tác vụ ngắn. Tốc độ build và lượng RAM tiết kiệm được còn tùy dự án.

Trong một [phép thử terminal giả lập (PTY)](scripts/test_top_pty.py) riêng với 100 tác vụ mô phỏng đang chạy, dấu hiệu đầu tiên của dữ liệu tác vụ xuất hiện sau **3,6 ms**. Xem [mã đo](bench/tinycorgi-bench/scripts/top-overhead.py) và [quy trình trên Linux](.github/workflows/release.yml) để chạy lại.

## Tìm nguyên nhân khi lệnh chạy chậm hoặc thất bại

```sh
tinycorgi status --verbose
tinycorgi stats --since 24h --efficiency
tinycorgi stats --runner cargo --compare-workers
tinycorgi explain JOB_ID
```

`status` cho biết lý do chờ, khóa và bộ nhớ đã dành trước. `stats` đọc lịch sử trên máy. Thay `JOB_ID` bằng mã lease của tác vụ đã kết thúc để xem chẩn đoán. Thêm `--json` để xử lý kết quả bằng script.

## Hỗ trợ nền tảng

| Nền tảng | Quản lý tiến trình và giới hạn |
| --- | --- |
| Linux | Dùng cgroup v2 khi `systemd --user` cấp quyền cần thiết. Nếu thiếu quyền, TinyCorgi giám sát nhóm tiến trình POSIX. Kiểm tra bằng `tinycorgi doctor`. |
| WSL2 | Dùng cơ chế Linux. Cgroup cần systemd cho người dùng và các controller được ủy quyền. WSL2 không thể đưa tiến trình Windows vào Win32 Job Object. |
| Windows | Win32 Job Objects quản lý cây tiến trình. Giới hạn bộ nhớ áp dụng cho phần bộ nhớ đã cam kết (commit). |
| macOS | Điều chỉnh QoS bằng `taskpolicy` khi có. Thu hồi nhóm tiến trình ban đầu và các tiến trình con còn theo dõi được. Xem `tinycorgi doctor --json`. |

Trên macOS, tiến trình con có thể thoát khỏi phạm vi thu hồi nếu tách nhóm và mất tiến trình cha trước khi được ghi nhận. Khởi động lại daemon cũng có thể làm mất thông tin nhận dạng chỉ lưu trong RAM.

## Kết nối trợ lý lập trình

Để dùng shim, chạy `tinycorgi shim install` rồi thêm thư mục được in ra vào `PATH`. Dùng `tinycorgi agent list` để xem các cách tích hợp và `tinycorgi agent detect --json` để tìm chương trình trên máy.

Với Pi, xem trước thay đổi bằng `tinycorgi agent setup pi --dry-run`, áp dụng bằng `tinycorgi agent setup pi` và gỡ bằng `tinycorgi agent remove pi`. Với VS Code, truyền thêm `--root <workspace>` khi cài hoặc gỡ.

Dùng `tinycorgi agent doctor pi` để kiểm tra chương trình, shim và daemon. Khi có tác vụ đang chạy, `tinycorgi agent verify pi` kiểm tra lease trong phiên hiện tại. Đặt `TINYCORGI_SESSION` riêng cho từng terminal và dùng chung giá trị đó với trợ lý trong terminal. Phiên có thể bao gồm cả lệnh bạn chạy từ shell.

Đăng ký `tinycorgi mcp` làm máy chủ MCP cục bộ qua stdio. Gọi `tinycorgi_run` để gửi lệnh và `tinycorgi_explain` để xem kết quả. Xem `tinycorgi hook --help` để tích hợp Claude Code, Codex hoặc Cursor.

<details>
<summary>Grok Build trên Linux hoặc WSL2</summary>

Mở terminal trong thư mục làm việc của dự án. Dùng hồ sơ Grok riêng và thư mục lưu tác vụ có quyền ghi. Thay đường dẫn ví dụ bằng đường dẫn thật đến TinyCorgi.

```sh
export GROK_HOME="$HOME/.grok-tinycorgi-example"
jobs_dir="$(pwd -P)/.tinycorgi/jobs"
install -d -m 700 "$GROK_HOME" "$jobs_dir"
grok mcp add --scope user tinycorgi -- /absolute/path/to/tinycorgi mcp --jobs-dir "$jobs_dir"
grok mcp doctor tinycorgi
grok --sandbox workspace
```

Máy chủ MCP cần truy cập được socket của daemon. Từ cùng terminal, dùng `tinycorgi wait --jobs-dir "$jobs_dir" JOB_ID` hoặc `tinycorgi logs --jobs-dir "$jobs_dir" JOB_ID` để theo dõi tác vụ.

</details>

<details>
<summary>Kiểm tra gói phát hành</summary>

[Quy trình đóng gói](.github/workflows/release.yml) tạo gói thử nghiệm cho Linux x86_64, Windows x86_64 và macOS arm64 khi có thay đổi liên quan trên `main`. Bạn cũng có thể chạy thủ công với SHA đầy đủ của commit hiện tại trên `main`.

Mỗi nền tảng kiểm tra gói, cài đặt tạm, thử năm chế độ preset, chạy `doctor --smoke`, kiểm tra thu hồi lease, nâng cấp và quay về 0.3.0-beta với lịch sử riêng. GitHub Actions giữ gói và kết quả xác minh trong bảy ngày. Xem [nhật ký thay đổi](CHANGELOG.md).

Dùng mã nguồn tại đúng commit, tải artifact `tinycorgi-package-<target>` phù hợp và giải nén lớp ngoài vào `dist/`. Giữ tệp nén bên trong và tệp `.sha256` cùng thư mục. Chạy từ thư mục gốc với Python 3.12.

```sh
python3 -B scripts/package_release.py verify --output-dir dist
```

Trên Windows, dùng `python` và giữ nguyên ký tự xuống dòng của mã nguồn. Công cụ kiểm tra mã băm, thông tin gói, tệp khóa phiên bản và giấy phép, chạy `--version` trong bản cài tạm rồi xóa bản cài đó.

</details>

## Đóng góp và giấy phép

Xem [hướng dẫn đóng góp](CONTRIBUTING.md) để kiểm tra trên máy và [chính sách bảo mật](SECURITY.md) để báo lỗi riêng tư. Bạn có thể chọn giấy phép [MIT](LICENSE-MIT) hoặc [Apache 2.0](LICENSE-APACHE).
