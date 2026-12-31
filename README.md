# pb-de-airflow — Runtime Airflow di VM

Repo ini hanya berisi **setup Airflow**: image, docker-compose, dan library
tambahan yang dibutuhkan task (ODBC Driver 18, venv dlt). DAG, config pipeline,
dan SQL ada di repo **pb-de-warehouse**, yang men-sync DAG-nya sendiri ke
`/data/airflow/dags`.

| Repo | Isi | Deploy |
|---|---|---|
| pb-de-airflow (ini) | Image, compose, `.env`, library | `scripts/deploy.sh`: VM `git pull`, `--rebuild` kalau image berubah |
| pb-de-warehouse | DAG, config YAML, SQL | `scripts/deploy.sh` di pb-de-warehouse: rsync ke `/data/airflow/dags` |

Airflow 3.3.2, LocalExecutor, metadata DB Postgres, semuanya container di satu
VM Compute Engine.

---

## Isi repo

```
docker/
  Dockerfile              Airflow 3.3.2 + ODBC Driver 18 + venv dlt (/opt/dlt-venv)
  docker-compose.yml      LocalExecutor + Postgres, volume ke /data
  .env.example            kunci & login UI; salin ke docker/.env di VM
  requirements-dlt.in     dependency venv dlt (yang diedit)
  requirements-dlt.txt    lock hasil compile (jangan diedit manual)
scripts/deploy.sh         sinkronkan VM dengan branch di GitHub
```

Kenapa image custom: image resmi `apache/airflow` tidak membawa ODBC Driver 18
(paket apt), dan dlt bentrok dengan dependency yang dikunci Airflow. Jadi dlt
dipasang di venv terpisah `/opt/dlt-venv`, dipanggil DAG pb-de-warehouse lewat
`ExternalPythonOperator`.

## Layout di VM

| Path | Isi |
|---|---|
| `/data/airflow/repo` | clone repo ini; compose dijalankan dari `docker/` |
| `/data/airflow/dags` | DAG dari pb-de-warehouse |
| `/data/airflow/{logs,config,plugins}` | milik Airflow |
| `/data/dlt` | file kerja dlt sementara (`DLT_DATA_DIR`), dihapus setelah task selesai |

Semuanya di disk data `/data`, bukan boot disk.

---

## Setup pertama

```bash
sudo git clone <url-repo> /data/airflow/repo

# Folder harus milik AIRFLOW_UID (default 50000). airflow-init hanya membuat
# folder yang belum ada, tidak mengubah pemiliknya.
sudo mkdir -p /data/airflow/{dags,logs,config,plugins} /data/dlt
sudo chown -R 50000:0 /data/airflow /data/dlt

# Jaringan Docker dipindah ke 172.16.0.0/24. Default Docker (docker0 =
# 172.17.0.0/16) bentrok dengan range VPC 172.17.x (airdash 172.17.20.0/22
# dll.): trafik VM ke sana nyasar ke docker0, bukan ke VPC.
# docker0 = 172.16.0.0/25; network compose diambil dari 172.16.0.128/25
# (maks 2 network /26, cukup untuk satu project compose).
# Kalau daemon.json sudah ada, gabungkan key-nya, jangan ditimpa.
echo '{"bip": "172.16.0.1/25", "default-address-pools": [{"base": "172.16.0.128/25", "size": 26}]}' \
  | sudo tee /etc/docker/daemon.json
sudo systemctl restart docker
ip route | grep 172.17 && echo "MASIH ADA ROUTE 172.17, cek daemon.json"

cd /data/airflow/repo/docker
sudo cp .env.example .env      # isi semua nilainya, ikuti komentar di file
sudo docker compose up -d --build
```

Setelah Airflow jalan:

1. Deploy DAG dari repo pb-de-warehouse (`./scripts/deploy.sh` di pb-de-warehouse).
2. Buat Airflow Connection ke database sumber, ikuti README pb-de-warehouse.
3. Unpause DAG (DAG baru selalu ter-pause: `DAGS_ARE_PAUSED_AT_CREATION`).

Simpan salinan `AIRFLOW__CORE__FERNET_KEY` di luar VM. Kalau hilang, semua
Connection yang tersimpan tidak bisa didekripsi.

## Deploy perubahan

Dari laptop (Git Bash di Windows, atau terminal biasa):

```bash
scripts/deploy.sh --dry-run   # cek saja: working tree bersih, sudah di-push
scripts/deploy.sh             # VM git pull ke branch aktif
scripts/deploy.sh --push      # git push dulu, lalu deploy
scripts/deploy.sh --rebuild   # + docker compose up -d --build
```

Yang sampai ke VM hanya commit yang sudah ada di GitHub. Script menolak kalau
ada perubahan lokal yang belum di-commit, ada file yang diubah langsung di VM,
atau branch di VM punya commit yang tidak ada di GitHub. `docker/.env` tidak
pernah ikut; isinya diatur langsung di VM.

`--rebuild` wajib kalau `Dockerfile`, `docker-compose.yml`, atau
`requirements-dlt.txt` berubah. Script memberi peringatan kalau lupa. Setelah
deploy, script mem-parse ulang DAG dan menampilkan import error, karena image
baru bisa membuat DAG pb-de-warehouse gagal di-import.

## Monitoring

Pengganti tab Monitoring Cloud Composer: Grafana di `http://<ip-vm>:3000`
(user `admin`, password `GRAFANA_ADMIN_PASSWORD` di `docker/.env`), dashboard
**Airflow Monitoring** jadi halaman utama.

```
Airflow --StatsD--> statsd-exporter --+
cadvisor (CPU/RAM/OOM per container) -+--> prometheus (30 hari, maks 2GB) --> grafana
node-exporter (CPU/RAM/disk VM) ------+
```

Isinya: health scheduler / DAG processor / triggerer (dari heartbeat), import
error, OOM kill, task & DAG run per state, slot executor & pool, task gagal,
task paling lama, durasi parse DAG, CPU & memori per container dibanding
`mem_limit`, disk `/data` dan boot disk.

Dashboard di-provision dari `docker/monitoring/grafana/airflow.json`; edit di
UI tidak tersimpan. Ubah lewat Grafana, *Export > JSON*, timpa file itu, commit.

Firewall `allow-grafana-3000` (0.0.0.0/0, tanpa target tag) membuka port 3000
ke internet untuk semua VM, termasuk VM ini. Jadi password Grafana wajib kuat.

## Mengubah versi

**dlt atau driver database**

1. Edit `docker/requirements-dlt.in`.
2. Compile ulang lock:
   `uv pip compile docker/requirements-dlt.in --python-version 3.12 -o docker/requirements-dlt.txt`
3. Samakan versinya di `requirements-dev.txt` repo pb-de-warehouse.
4. Commit, lalu `scripts/deploy.sh --rebuild`.

Hanya paket `dlt` (Apache 2.0). Jangan pasang `dlthub`, itu produk berbayar
yang berbeda.

**Airflow**

Ganti tag `FROM` di `Dockerfile` dan `image:` di `docker-compose.yml`. Tag
`-python3.12` wajib dipertahankan karena `requirements-dlt.txt` di-lock untuk
Python 3.12. Cek dulu DAG pb-de-warehouse di versi baru sebelum deploy.

---

## Troubleshoot

### `ValueError: The value api_auth/jwt_secret must be set!`

Hampir selalu penulisan `docker/.env`:

- tulis polos: `KEY=abc123`
- **jangan** pakai tanda kutip: `KEY="abc123"`
- **jangan** ada spasi di sekitar `=`
- **jangan** ada karakter `#` di dalam nilai (dianggap awal komentar)

### `Can't open lib 'ODBC Driver 18 for SQL Server'`

Container masih memakai image lama.

```bash
sudo docker compose build --no-cache && sudo docker compose up -d
sudo docker compose run --rm airflow-cli odbcinst -q -d
```

### Task mati tanpa traceback (OOM)

Dengan LocalExecutor, task jalan sebagai subprocess di container scheduler.
`mem_limit: 10g` scheduler dihitung untuk 4 slot sekaligus
(`AIRFLOW__CORE__PARALLELISM: '4'`). Cek:

```bash
sudo docker inspect --format '{{.State.OOMKilled}}' $(sudo docker compose ps -q airflow-scheduler)
```

Yang dicoba berurutan: kecilkan `max_active_tasks` DAG bronze (jumlah tabel yang
di-copy bersamaan, di `dags/medallion/dags.py` pb-de-warehouse), lalu kecilkan
`PARALLELISM` di compose.

### Disk penuh

```bash
df -h /data
du -sh /data/airflow/logs /data/dlt
```

Log Airflow tidak dibersihkan otomatis. Pasang cron di VM:

```bash
0 3 * * * find /data/airflow/logs -type f -mtime +30 -delete
0 3 * * * find /data/airflow/logs -type d -empty -delete
```

`/data/dlt` hanya berisi folder kerja sementara per task (Parquet sebelum
di-upload ke GCS), yang dihapus begitu task selesai. State dlt (cursor
incremental) disimpan di bucket bronze (folder `_dlt_*`), bukan di sini. Jadi
folder ini boleh dikosongkan saat tidak ada DAG yang jalan. Isinya yang tertinggal
lama berarti sisa task yang mati paksa (mis. OOM).
