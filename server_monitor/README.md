# Linux 财报增量监控器

统一监控最初目标公司的官方财报来源：

- SEC EDGAR：英伟达、AMD、Intel、Alphabet/Google、Microsoft、Meta/Facebook、Amazon、Micron。
- 台积电 IR：台积电官方合并/非合并 PDF。
- Samsung IR：三星官方审阅/审计 PDF。
- OpenDART：三星与 SK 海力士的季度、半年度、年度原始申报 ZIP。
- 巨潮资讯：中芯国际、华虹半导体、长鑫科技的完整定期报告 PDF。

AWS 是 Amazon 的业务分部，不是独立申报主体，因此配置为 Amazon 别名，不重复下载。

## 安装

```bash
git clone https://github.com/tdd22/financial_crawl.git /opt/financial-crawl
cd /opt/financial-crawl
python3 -m venv .venv
.venv/bin/pip install -r server_monitor/requirements.txt
.venv/bin/playwright install chromium
cp server_monitor/config.example.json /etc/financial-report-monitor.json
cp server_monitor/.env.example /etc/financial-report-monitor.env
sudo chmod 600 /etc/financial-report-monitor.env
```

创建专用运行用户和数据目录：

```bash
sudo useradd --system --home /opt/financial-crawl --shell /usr/sbin/nologin finance || true
sudo mkdir -p /data/financial-reports
sudo chown -R finance:finance /data/financial-reports /opt/financial-crawl
```

编辑 `/etc/financial-report-monitor.env`：

```bash
SEC_USER_AGENT="financial-report-monitor your-real-email@example.com"
DART_API_KEY="your-opendart-key"
FIN_REPORT_ROOT="/data/financial-reports"
REPORT_WEBHOOK_URL=""
```

不要把真实 DART 密钥提交到 Git。

## 首次历史回补

```bash
cd /opt/financial-crawl/server_monitor
set -a; source /etc/financial-report-monitor.env; set +a
/opt/financial-crawl/.venv/bin/python monitor.py --config /etc/financial-report-monitor.json sync --backfill
```

只回补一家：

```bash
/opt/financial-crawl/.venv/bin/python monitor.py --config /etc/financial-report-monitor.json sync --company NVIDIA --backfill
```

## 每小时执行

```bash
sudo cp deploy/financial-report-monitor.service /etc/systemd/system/
sudo cp deploy/financial-report-monitor.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now financial-report-monitor.timer
systemctl list-timers financial-report-monitor.timer
```

根据服务器实际路径和用户修改 service 中的 `User`、`Group`、`WorkingDirectory` 和 Python 路径。定时任务每小时运行一次；SQLite 状态库会按监管申报编号或官方 URL 去重，已经成功下载且仍存在的文件不会重复下载。

也可以不用 systemd，直接常驻：

```bash
python monitor.py --config /etc/financial-report-monitor.json watch --interval 3600
```

## 文件组织

```text
/data/financial-reports/
  公司名/
    公司_发布日期_报告开始日期-报告截止日期_文件类型.原扩展名
    manifest.csv
    说明.md
  .monitor-state.sqlite3
```

季度/中期累计报表按来源的实际口径命名。SEC 10-Q 优先读取 inline XBRL 的三个月区间；10-K 优先读取全年 XBRL 区间。台积电、三星、DART 和巨潮报告按其官方报告标签映射为累计期间。

## 常用命令

```bash
# 只检查，不下载
python monitor.py --config /etc/financial-report-monitor.json sync --dry-run

# 只同步几家公司
python monitor.py --config /etc/financial-report-monitor.json sync --company TSMC --company "SK hynix"

# 验证文件是否缺失或被修改
python monitor.py --config /etc/financial-report-monitor.json verify

# 查看日志
journalctl -u financial-report-monitor.service -n 200 --no-pager
```

设置 `REPORT_WEBHOOK_URL` 后，新文件会以 JSON `{text, content}` 发送到 Webhook。未设置时仍会写 systemd 日志。
