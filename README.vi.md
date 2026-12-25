<p align="center"><img src="assets/tinycorgi-banner.svg" width="100%" alt="TinyCorgi"></p>
<h1 align="center">TinyCorgi</h1>
<p align="center"><strong>Nhiều agent cùng build và test trên một máy, dùng chung một ngân sách RAM.</strong></p>
<p align="center"><a href="README.md">English</a> · <b>Tiếng Việt</b> &nbsp; · &nbsp; <a href="#chọn-công-cụ">So sánh</a> &nbsp; · &nbsp; <a href="#chạy-thử">Chạy thử</a> &nbsp; · &nbsp; <a href="#benchmark">Benchmark</a> &nbsp; · &nbsp; <a href="#kết-nối-trợ-lý-lập-trình">Kết nối agent</a></p>
<p align="center"><strong>Experimental beta · cài từ mã nguồn · chưa phát hành binary</strong></p>

`cargo build -j 4` giới hạn số worker của một lượt build. Nếu ba agent cùng chạy lệnh này ở ba worktree, máy có thể phải chia RAM cho tới 12 worker.

**TinyCorgi điều phối các lệnh độc lập từ nhiều terminal và AI agent trên cùng một máy.** Với những lệnh bạn chạy qua TinyCorgi, bộ lập lịch quyết định khi nào lệnh có thể bắt đầu và chọn số worker cho các công cụ được hỗ trợ. Nhờ vậy, một bộ test nhỏ vẫn có cơ hội chạy song song với lượt build lớn mà bạn không phải tự chỉnh từng terminal.

![TinyCorgi hiển thị bốn tác vụ đang chạy và một tác vụ đang chờ khóa](assets/tinycorgi-top.gif)

### Video giới thiệu 41 giây

<video controls muted playsinline width="100%" poster="assets/tinycorgi-top.png">
  <source src="assets/tinycorgi-marketing.mp4" type="video/mp4">
</video>

[Tải video marketing](assets/tinycorgi-marketing.mp4) · [Mã nguồn render video](scripts/create_marketing_video.py)

*Máy còn RAM, vì sao `opencode/ui` vẫn chờ?* Mở **Locks**, bạn sẽ thấy `codex/ui` đang giữ khóa `cargo:ui`. Bốn tác vụ khác vẫn chạy. [Xem ảnh tĩnh](assets/tinycorgi-top.png) · `tinycorgi top --demo`

## Khi máy gần hết RAM, TinyCorgi làm gì?

- **Khi bạn để TinyCorgi chọn số worker**, chẳng hạn với `tinycorgi run -- cargo build`, [bộ lập lịch](crates/tinycorgi-core/src/scheduler.rs) sẽ thử phương án ít worker hơn nếu RAM không đủ. Khi có dữ liệu, [bộ ước tính](crates/tinycorgi-core/src/estimator.rs) dùng mức RAM cao nhất và số worker của các lần chạy trước.
- **Khi bạn chỉ định `tinycorgi run -- cargo build -j 4`**, TinyCorgi tính ngân sách cho bốn worker. Nếu chưa đủ RAM, lệnh sẽ chờ và giữ nguyên `-j 4`.
- **Khi RAM tăng mạnh về cuối lượt build**, TinyCorgi vẫn giữ phần đã dự trù từ đầu. Nếu mức dùng vượt dự tính, TinyCorgi nâng mức dự trù lên 110% lượng RAM quan sát được. Khi tính RAM còn có thể cấp, TinyCorgi chỉ trừ thêm phần đã dự trù mà tác vụ chưa dùng.

Trong một [lượt build mô phỏng](crates/tinycorgi-core/tests/fixtures/late_peak_reservation_trace.jsonl), mức dùng RAM tăng từ 900 lên 2.600 MB. TinyCorgi nâng mức dự trù từ 1.725 lên 2.860 MB và để lượt build tiếp theo chờ. [Bài kiểm thử](crates/tinycorgi-core/tests/trace_replay.rs) xác nhận quyết định này. Mức dự trù dùng để xếp lịch, không bảo đảm tiến trình sẽ bị giới hạn RAM ở mức đó.

## Chọn công cụ

| Nhu cầu chính | Công cụ phù hợp | Lý do |
| --- | --- | --- |
| Giới hạn số tác vụ song song trong một lượt build Cargo | [Cargo `build.jobs`](https://doc.rust-lang.org/cargo/reference/config.html#buildjobs) | Đặt trực tiếp độ song song của lượt build. |
| Xếp hàng các lệnh nặng trên Linux hoặc WSL2 mà không cần daemon | [buildlock](https://github.com/Ice-Hazymoon/buildlock) | Một script Bash kiểm tra tải hệ thống và ghi nhận mức RAM cao nhất của từng lệnh. |
| Xếp lịch theo lịch sử dùng RAM và tự chạy lại tác vụ phù hợp khi máy quá tải | [Robosled](https://robosled.dev/) | Có thể dừng rồi chạy lại lệnh được phép khởi động lại khi bộ nhớ chịu áp lực lớn. |
| Tìm agent nào đang khiến máy bận | [Throt](https://github.com/cfcromn/Throt) | Theo dõi cây tiến trình của từng agent và cho phép bật thêm chức năng điều phối. |
| Phối hợp nhiều lượt build độc lập, số worker và quyền truy cập tài nguyên chung | **TinyCorgi** | Kết hợp dự trù RAM, cờ worker, mức ưu tiên và khóa theo tên trên Linux, WSL2, macOS và Windows chạy trực tiếp. |

Bảng trên đối chiếu cách dùng theo tài liệu từng dự án. [Benchmark](#benchmark) bên dưới chỉ đo TinyCorgi.

## Chạy thử

> **Experimental beta**. Hiện có thể cài từ mã nguồn để chạy demo hoặc thử trên workload nhỏ. Binary chỉ được phát hành sau khi CI, provenance và packaging gate hoàn tất.

<details>
<summary>Cài binary đã kiểm tra khi có bản phát hành</summary>

Trên [Releases](https://github.com/BrianNguyen29/tiny-corgi/releases), tải gói và tệp `.sha256` cùng tên cho Linux x86-64, Windows x86-64 hoặc macOS arm64. Nếu chưa có gói phù hợp, hãy cài từ mã nguồn theo hướng dẫn bên dưới.

1. Trong thư mục tải về, chạy `sha256sum -c ARCHIVE.sha256` trên Linux hoặc `shasum -a 256 -c ARCHIVE.sha256` trên macOS. Trên Windows, đối chiếu `(Get-FileHash ARCHIVE -Algorithm SHA256).Hash` với trường đầu tiên trong `ARCHIVE.sha256`. Thay `ARCHIVE` bằng tên gói gồm cả phần mở rộng. Dừng nếu mã băm khác nhau.
2. Giải nén vào thư mục mới. Đối chiếu commit trong `release-metadata.json` với tag phát hành. Thêm thư mục chứa `tinycorgi` hoặc `tinycorgi.exe` vào `PATH`. Chạy `tinycorgi --version` và `tinycorgi doctor`.
3. Trước khi chuyển phiên bản, chờ các tác vụ kết thúc, dừng daemon cũ và giữ lại thư mục cũ. Cài lại shim nếu có. Để quay lại phiên bản trước, làm lại các bước chuyển phiên bản với thư mục cũ.

</details>

Cài từ mã nguồn với Rust 1.95 trở lên. Đây là cách cài được khuyến nghị trong giai đoạn beta. Đảm bảo thư mục chứa các chương trình do Cargo cài đặt đã có trong `PATH`.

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

**Từ lúc xin đến lúc nhận lease mất bao lâu?** Trong sáu nhóm tác vụ ngắn, độ trễ p95 dao động từ **184 đến 190 µs**. [Lần đo bản release Linux x86-64 tại `418ea8c`](https://github.com/BrianNguyen29/tiny-corgi/actions/runs/51522932323) cũng so sánh độ trễ khi bật và tắt TUI, có đảo thứ tự và có lượt đối chứng.

| Thứ tự mở TUI | p95 tác vụ, nhóm đầu | p95 tác vụ, nhóm sau | p95 xét cấp quyền chạy, đầu → sau |
| --- | ---: | ---: | ---: |
| Tắt → Tắt | 94 ms | 94 ms | 184 → 188 µs |
| Tắt → Bật | 92 ms | 91 ms | 186 → 190 µs |
| Bật → Tắt | 95 ms | 92 ms | 188 → 184 µs |

Mỗi hàng gồm hai nhóm, mỗi nhóm chạy 30 lệnh Python qua TinyCorgi. Mỗi lệnh ngủ 50 ms. Cột cuối đo tại client, bao gồm cả giao tiếp với daemon. Phép đo chi phí TUI này chưa cho biết mức tăng tốc build, lượng RAM tiết kiệm hay khả năng giảm OOM.

Trong một [phép thử terminal giả lập (PTY)](scripts/test_top_pty.py) riêng với 100 tác vụ mô phỏng đang chạy, dấu hiệu đầu tiên của dữ liệu tác vụ xuất hiện sau **3,6 ms**. Xem [mã đo](bench/tinycorgi-bench/scripts/top-overhead.py) và [quy trình trên Linux](.github/workflows/release.yml) để chạy lại.

## Tìm nguyên nhân khi lệnh chạy chậm hoặc thất bại

```sh
tinycorgi status --verbose
tinycorgi stats --since 24h --efficiency
tinycorgi stats --runner cargo --compare-workers --efficiency
tinycorgi explain JOB_ID
```

`status` cho biết lý do chờ, khóa và bộ nhớ đã dành trước. `stats` đọc lịch sử trên máy. Thay `JOB_ID` bằng mã lease của tác vụ đã kết thúc để xem chẩn đoán. Thêm `--json` để xử lý kết quả bằng script.

`stats` đối chiếu đỉnh bộ nhớ với dự trù ban đầu theo số worker. Mẫu thiếu một trong hai giá trị được bỏ qua. Nếu dự trù tối thiểu vượt trần ngay cả khi máy rảnh, `run` trả mã 78. Dùng `explain` để xem ngân sách và số worker gợi ý. Hết thời gian chờ tạm thời trả mã 75.

## Hỗ trợ nền tảng

| Nền tảng | Quản lý tiến trình và giới hạn |
| --- | --- |
| Linux | Dùng cgroup v2 khi `systemd --user` cấp quyền cần thiết. Nếu thiếu quyền, TinyCorgi giám sát nhóm tiến trình POSIX. Kiểm tra bằng `tinycorgi doctor`. |
| WSL2 | Dùng cơ chế Linux. Cgroup cần systemd cho người dùng và các controller được ủy quyền. WSL2 không thể đưa tiến trình Windows vào Win32 Job Object. |
| Windows | Win32 Job Objects quản lý cây tiến trình. Giới hạn bộ nhớ áp dụng cho phần bộ nhớ đã cam kết (commit). |
| macOS | Điều chỉnh QoS bằng `taskpolicy` khi có. Thu hồi nhóm tiến trình ban đầu và các tiến trình con còn theo dõi được. Xem `tinycorgi doctor --json`. |

Trên macOS, tiến trình con có thể thoát khỏi phạm vi thu hồi nếu tách nhóm và mất tiến trình cha trước khi được ghi nhận. Khởi động lại daemon cũng có thể làm mất thông tin nhận dạng chỉ lưu trong RAM.

## Kết nối trợ lý lập trình

Daemon cấp quyền chạy (lease). CLI khởi chạy lệnh tại thư mục làm việc hiện tại, giữ nguyên terminal, cách dùng Ctrl+C và mã thoát. Khi nhận được lease hợp lệ từ lệnh cha, shim của lệnh con dùng lại lease đó để tránh xếp hàng hai lần.

| Cách tích hợp | Bước đầu tiên |
| --- | --- |
| Lệnh có sẵn trong shell | Chạy `tinycorgi shim install` và thêm thư mục được in ra vào `PATH`. |
| Trình khởi chạy được hỗ trợ | Chạy `tinycorgi agent list`, rồi xem trước cấu hình mẫu với `tinycorgi agent setup pi --dry-run`. |
| MCP | Đăng ký `tinycorgi mcp` qua stdio. Dùng `tinycorgi_run` và `tinycorgi_explain`. |
| Hook cho Claude Code, Codex hoặc Cursor | Chạy `tinycorgi hook --help` để xem các tùy chọn tích hợp. |

Đặt `TINYCORGI_SESSION` riêng cho từng terminal và dùng chung giá trị đó với agent trong terminal. Thêm `--lock repo:fixtures` vào các lệnh cần lần lượt cập nhật cùng một bộ dữ liệu test trong repo.

## Đóng góp và giấy phép

Xem [hướng dẫn đóng góp](CONTRIBUTING.md) để kiểm tra trên máy và [chính sách bảo mật](SECURITY.md) để báo lỗi riêng tư. Bạn có thể chọn giấy phép [MIT](LICENSE-MIT) hoặc [Apache 2.0](LICENSE-APACHE).
