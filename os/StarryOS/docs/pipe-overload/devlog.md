# 开发记录

综合实验：StarryOS 匿名管道的过载统计。按时间顺序记录做了什么、遇到什么、怎么解决。
本实验的代码、测试和报告在 AI（Claude Code）协助下完成，过程记录见本文件和提交历史。

## 2026-11-13　选题

- 组件：`rcore-os/tgoskits` 的 `bananapi` 分支，`os/StarryOS/kernel/src/file/pipe.rs`。
- 目标：给管道加一个查询接口，返回写者等待次数与时长、非阻塞写失败次数、缓冲区最高占用量。
- 通读 `pipe.rs`，确认已有的语义：非阻塞写空间不足返回 `EAGAIN`；不超过 4 KiB 的写入是原子的；
  默认容量 64 KiB，可用 `F_SETPIPE_SZ` 调整，上限 1 MiB；`FIONREAD` 返回当前字节数。

## 2026-12-26　环境

- 开发机：Ubuntu 22.04，x86_64，16 核。没有 root 权限，没有 Docker。
- 机器上只有 QEMU 7.0.0；仓库 `README_CN.md` 要求与 CI 一致的 10.2.1。
  在用户目录下从源码编译 QEMU 10.2.1（只编 `riscv64-softmmu`）。
  `configure` 第一次失败，提示缺 Python 模块 `tomli`，`pip install --user tomli` 后通过。
- Rust 工具链由仓库的 `rust-toolchain.toml` 固定为 `nightly-2026-07-15`，`rustup` 自动安装。
- 基线：不改代码，先跑上游已有的管道系统测试，确认环境可用：
  `cargo xtask starry test qemu --arch riscv64 -c qemu/system/syscall-test-pipe-syscalls`。
  这一步前后失败了五次，每次缺一样东西，按出现顺序：
  1. 内核依赖 `lwprintf-rs` 的构建脚本要调用 `riscv64-linux-musl-gcc`。从仓库 `container/Dockerfile`
     里写的地址下载预编译的 musl 交叉工具链，解压到用户目录。
  2. 下载根文件系统镜像超时。开发机访问 GitHub 时好时坏。改为在另一台机器上下载镜像，核对
     SHA-256 与官方登记一致后拷到开发机，在开发机本地起一个只监听 127.0.0.1 的文件服务，
     把 `tmp/axbuild/.image.toml` 里的登记地址指向它。`tmp/` 不在版本控制里，仓库内容没有改。
  3. 缺用户态模拟器 `qemu-riscv64`。在同一份 QEMU 源码上补编 `riscv64-linux-user`。
  4. 缺宿主机 `clang`。用 `apt-get download` 取 `clang-14` 等三个包，`dpkg -x` 解到用户目录，
     写一个设置 `LD_LIBRARY_PATH` 的包装脚本。
  5. 自己编的 QEMU 没有用户态网络后端。同样用 `apt-get download` 取 `libslirp-dev`，
     重新 `configure --enable-slirp`。
- 基线通过：39 项，日志 `logs/baseline-upstream-pipe-syscalls.log`。

## 2026-12-26　实现

- 建分支 `pipe-overload-stats`。
- 先读 `poll_io`（`os/arceos/modules/axtask/src/future/poll.rs`）。发现它在登记唤醒器之后会再执行一次
  闭包，所以一次 `write` 调用里闭包至少执行两次。由此确定：非阻塞失败不能在闭包里计数，
  要放在 `poll_io` 返回之后；阻塞等待用一个 `Option` 局部变量保证只记第一次。
- 计数器 `OverloadCounters` 放进 `PipeState`，与缓冲区共用一把锁。
- 最高水位最初写在写函数的闭包里。改到 `copy_from` 末尾：所有字节都经过这里，而且这样
  宿主单元测试可以直接测到。
- 接口：`PIPE_IOC_GET_OVERLOAD`（`_IOR('P', 0x53, 40 字节)`）和 `PIPE_IOC_RESET_OVERLOAD`
  （`_IO('P', 0x54)`）。清零时最高水位取当前占用量。

## 2026-12-26　测试

- 用户态系统测试 `test-pipe-overload-stats`：10 组 75 项，第一次运行全部通过。
- 对照：把 `pipe.rs` 恢复为上游版本再跑同一个测试，49 通过、26 失败（`ioctl` 返回 `ENOTTY`）。
- 内核内测试（`cargo xtask ktest qemu -p starry-kernel --test axtest_kernel --arch riscv64`）：
  新增 2 个，连同原有的管道测试都通过。
- 宿主单元测试（`cargo test -p starry-kernel file::pipe`）：6 个通过，其中新增 2 个。
  `cargo xtask test --since HEAD` 只看已提交的改动，改动未提交时选不到任何包，所以直接用 `cargo test`。
- 静态检查：`cargo xtask clippy --package starry-kernel` 要检查四个架构，本机只有 RISC-V 的
  交叉编译器，在 aarch64 上失败。改为只对 RISC-V 目标运行同一条 `cargo clippy` 命令，无警告。
- 回归：上游的 `syscall-test-pipe-syscalls`、`test-pipe-poll-close`、`bugfix-bug-pipe-fd-errno`
  在改动后的内核上通过。

## 2026-12-26　实验

- 实验程序 `pipe-overload-control-loop`：4 个 100 Hz 的周期进程往一条管道写 600 字节的记录，
  父进程读。五个场景，每个 4 秒。
- 写程序时遇到的一个问题：父进程要在写者都结束后查统计，所以自己必须留着管道，
  这样读端就等不到文件结尾。改为读者非阻塞读，写者通过另一条管道报告结果，全部报告后停止。
- 跑了三轮，每轮重新启动 QEMU。程序内置的核对等式三轮都成立；各项数值三轮相差在百分之几以内
  （例如丢失条数 424、428、424）。数据和解读见报告第 6 节。
- 最高水位是 57600 而不是 65536，对应每个 4 KiB 格子只放 6 条 600 字节记录、16 格共 96 条。
  这与 11-13 读源码时的估计（约 96 条）一致。

## 没有做的

- 没有上 K3 开发板；没有做训练实验；没有与 Linux 对照；只跑了 RISC-V 64 位。原因见报告第 8 节。
