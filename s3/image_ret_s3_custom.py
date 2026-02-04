"""
S3 Image Downloader - Tkinter Application
Downloads images from AWS S3 with filtering, auto-download, and credential management.
"""

import os
import json
import threading
import queue
import time
import base64
from datetime import datetime
from pathlib import Path

import tkinter as tk
from tkinter import ttk, messagebox, filedialog
from tkcalendar import DateEntry

import boto3
from botocore.exceptions import ClientError, NoCredentialsError, EndpointConnectionError
from PIL import Image, ImageTk


# ---------------------------------------------------------------------------
# S3Client
# ---------------------------------------------------------------------------
class S3Client:
    """Wrapper around boto3 for S3 operations."""

    def __init__(self):
        self.client = None
        self.connected = False

    def connect(self, access_key=None, secret_key=None, region=None):
        try:
            if access_key and secret_key:
                self.client = boto3.client(
                    "s3",
                    aws_access_key_id=access_key,
                    aws_secret_access_key=secret_key,
                    region_name=region or "us-east-1",
                )
            else:
                self.client = boto3.client("s3", region_name=region or "us-east-1")
            self.client.list_buckets()
            self.connected = True
            return True, "Connected successfully"
        except NoCredentialsError:
            self.connected = False
            return False, "No AWS credentials found."
        except ClientError as e:
            self.connected = False
            return False, f"AWS error: {e.response['Error']['Message']}"
        except EndpointConnectionError as e:
            self.connected = False
            return False, f"Connection error: {e}"
        except Exception as e:
            self.connected = False
            return False, f"Error: {e}"

    def list_buckets(self):
        if not self.connected:
            return []
        try:
            resp = self.client.list_buckets()
            return [b["Name"] for b in resp.get("Buckets", [])]
        except Exception:
            return []

    def get_date_range(self, bucket):
        oldest = None
        newest = None
        try:
            paginator = self.client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=bucket):
                for obj in page.get("Contents", []):
                    dt = obj["LastModified"]
                    if oldest is None or dt < oldest:
                        oldest = dt
                    if newest is None or dt > newest:
                        newest = dt
        except Exception:
            pass
        return oldest, newest

    def list_objects(self, bucket, name_pattern="", file_types=None, date_start=None, date_end=None):
        results = []
        try:
            paginator = self.client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=bucket):
                for obj in page.get("Contents", []):
                    key = obj["Key"]
                    filename = key.rsplit("/", 1)[-1] if "/" in key else key
                    if not filename:
                        continue
                    if file_types:
                        ext = filename.rsplit(".", 1)[-1].lower() if "." in filename else ""
                        if ext not in file_types:
                            continue
                    if name_pattern and not filename.lower().startswith(name_pattern.lower()):
                        continue
                    dt = obj["LastModified"]
                    if date_start and dt.date() < date_start:
                        continue
                    if date_end and dt.date() > date_end:
                        continue
                    results.append({"Key": key, "Size": obj["Size"], "LastModified": dt})
        except Exception:
            pass
        return results

    def download_file(self, bucket, key, local_path):
        try:
            os.makedirs(os.path.dirname(local_path), exist_ok=True)
            self.client.download_file(bucket, key, local_path)
            return True, f"Downloaded: {key}"
        except Exception as e:
            return False, f"Failed to download {key}: {e}"


# ---------------------------------------------------------------------------
# CredentialStore - base64-encoded credential storage
# ---------------------------------------------------------------------------
class CredentialStore:
    """Manages saved AWS credentials in a JSON file with base64 encoding."""

    def __init__(self, config_dir):
        self.config_dir = Path(config_dir)
        self.config_dir.mkdir(parents=True, exist_ok=True)
        self.config_file = self.config_dir / "credentials.json"
        self.credentials = {}
        self.load()

    def _encode(self, text):
        return base64.b64encode(text.encode()).decode()

    def _decode(self, text):
        return base64.b64decode(text.encode()).decode()

    def load(self):
        if self.config_file.exists():
            try:
                with open(self.config_file, "r") as f:
                    data = json.load(f)
                self.credentials = {c["name"]: c for c in data.get("credentials", [])}
            except Exception:
                self.credentials = {}

    def save(self):
        data = {"credentials": list(self.credentials.values())}
        with open(self.config_file, "w") as f:
            json.dump(data, f, indent=2)

    def add(self, name, access_key, secret_key, region):
        self.credentials[name] = {
            "name": name,
            "access_key": self._encode(access_key),
            "secret_key": self._encode(secret_key),
            "region": region,
        }
        self.save()

    def delete(self, name):
        if name in self.credentials:
            del self.credentials[name]
            self.save()

    def get(self, name):
        cred = self.credentials.get(name)
        if not cred:
            return None
        return {
            "name": cred["name"],
            "access_key": self._decode(cred["access_key"]),
            "secret_key": self._decode(cred["secret_key"]),
            "region": cred["region"],
        }

    def list_names(self):
        return list(self.credentials.keys())


# ---------------------------------------------------------------------------
# AutoDownloader
# ---------------------------------------------------------------------------
class AutoDownloader:
    """Background thread that runs download cycles on a timer."""

    def __init__(self, download_func, msg_queue):
        self.download_func = download_func
        self.msg_queue = msg_queue
        self._thread = None
        self._stop_event = threading.Event()
        self.interval_seconds = 0
        self.batch_size = 0
        self.running = False
        self.seconds_remaining = 0

    def start(self, interval_seconds, batch_size):
        if self.running:
            return
        self.interval_seconds = interval_seconds
        self.batch_size = batch_size
        self._stop_event.clear()
        self.running = True
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self):
        self._stop_event.set()
        self.running = False

    def _run(self):
        while not self._stop_event.is_set():
            self.msg_queue.put(("auto_status", "Running download cycle..."))
            try:
                self.download_func(self.batch_size)
            except Exception as e:
                self.msg_queue.put(("log", f"Auto-download error: {e}"))
            self.msg_queue.put(("auto_status", "Cycle complete. Waiting..."))

            self.seconds_remaining = self.interval_seconds
            while self.seconds_remaining > 0 and not self._stop_event.is_set():
                self.msg_queue.put(("countdown", self.seconds_remaining))
                time.sleep(1)
                self.seconds_remaining -= 1

        self.running = False
        self.msg_queue.put(("auto_status", "Auto-download stopped"))
        self.msg_queue.put(("countdown", 0))


# ---------------------------------------------------------------------------
# Main Application
# ---------------------------------------------------------------------------
class S3ImageDownloaderApp:

    def __init__(self, root):
        self.root = root
        self.root.title("S3 Image Downloader")
        self.root.geometry("900x800")
        self.root.minsize(800, 700)

        self.s3 = S3Client()
        self.script_dir = Path(__file__).resolve().parent
        self.cred_store = CredentialStore(self.script_dir / "config")
        self.msg_queue = queue.Queue()
        self.auto_downloader = AutoDownloader(self._auto_download_cycle, self.msg_queue)
        self.download_folder = tk.StringVar(value=str(self.script_dir / "downloads"))
        self.thumbnails = []
        self.all_buckets = []
        self._editing_cred_name = None  # tracks original name when editing a credential

        self._build_ui()
        self._poll_queue()

    # -----------------------------------------------------------------------
    # UI
    # -----------------------------------------------------------------------
    def _build_ui(self):
        self.notebook = ttk.Notebook(self.root)
        self.notebook.pack(fill=tk.BOTH, expand=True, padx=5, pady=5)

        self._build_credentials_tab()
        self._build_download_tab()

        self._build_bottom()

    # ===== Tab 1: Credentials Management =====
    def _build_credentials_tab(self):
        tab = ttk.Frame(self.notebook)
        self.notebook.add(tab, text="Credentials")

        # --- Add / Edit credential ---
        form_frame = ttk.LabelFrame(tab, text="Add / Edit Credential", padding=10)
        form_frame.pack(fill=tk.X, padx=10, pady=10)

        ttk.Label(form_frame, text="Name:").grid(row=0, column=0, sticky=tk.W, pady=3)
        self.cred_name_var = tk.StringVar()
        ttk.Entry(form_frame, textvariable=self.cred_name_var, width=30).grid(row=0, column=1, padx=5, pady=3, sticky=tk.W)

        ttk.Label(form_frame, text="Access Key ID:").grid(row=1, column=0, sticky=tk.W, pady=3)
        self.cred_ak_var = tk.StringVar()
        ttk.Entry(form_frame, textvariable=self.cred_ak_var, width=45).grid(row=1, column=1, padx=5, pady=3, sticky=tk.W)

        ttk.Label(form_frame, text="Secret Access Key:").grid(row=2, column=0, sticky=tk.W, pady=3)
        self.cred_sk_var = tk.StringVar()
        ttk.Entry(form_frame, textvariable=self.cred_sk_var, width=45, show="*").grid(row=2, column=1, padx=5, pady=3, sticky=tk.W)

        ttk.Label(form_frame, text="Region:").grid(row=3, column=0, sticky=tk.W, pady=3)
        self.cred_region_var = tk.StringVar(value="us-east-1")
        ttk.Entry(form_frame, textvariable=self.cred_region_var, width=20).grid(row=3, column=1, padx=5, pady=3, sticky=tk.W)

        btn_row = ttk.Frame(form_frame)
        btn_row.grid(row=4, column=0, columnspan=2, pady=10)
        ttk.Button(btn_row, text="Save Credential", command=self._save_credential).pack(side=tk.LEFT, padx=5)
        ttk.Button(btn_row, text="Clear Form", command=self._clear_cred_form).pack(side=tk.LEFT, padx=5)

        # --- Saved credentials list ---
        list_frame = ttk.LabelFrame(tab, text="Saved Credentials", padding=10)
        list_frame.pack(fill=tk.BOTH, expand=True, padx=10, pady=(0, 10))

        columns = ("name", "region", "access_key_hint")
        self.cred_tree = ttk.Treeview(list_frame, columns=columns, show="headings", height=6)
        self.cred_tree.heading("name", text="Name")
        self.cred_tree.heading("region", text="Region")
        self.cred_tree.heading("access_key_hint", text="Access Key (hint)")
        self.cred_tree.column("name", width=200)
        self.cred_tree.column("region", width=120)
        self.cred_tree.column("access_key_hint", width=200)
        tree_scroll = ttk.Scrollbar(list_frame, orient=tk.VERTICAL, command=self.cred_tree.yview)
        self.cred_tree.configure(yscrollcommand=tree_scroll.set)
        self.cred_tree.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        tree_scroll.pack(side=tk.RIGHT, fill=tk.Y)

        cred_btn_row = ttk.Frame(tab)
        cred_btn_row.pack(fill=tk.X, padx=10, pady=(0, 10))
        ttk.Button(cred_btn_row, text="Edit Selected", command=self._edit_credential).pack(side=tk.LEFT, padx=5)
        ttk.Button(cred_btn_row, text="Delete Selected", command=self._delete_credential).pack(side=tk.LEFT, padx=5)

        self._refresh_cred_list()

    def _refresh_cred_list(self):
        self.cred_store.load()
        for item in self.cred_tree.get_children():
            self.cred_tree.delete(item)
        for name in self.cred_store.list_names():
            cred = self.cred_store.get(name)
            ak_hint = cred["access_key"][:4] + "****" + cred["access_key"][-4:] if len(cred["access_key"]) > 8 else "****"
            self.cred_tree.insert("", tk.END, values=(name, cred["region"], ak_hint))
        # Also update the credential dropdown on Tab 2 if it exists
        if hasattr(self, "cred_select_combo"):
            names = self.cred_store.list_names()
            self.cred_select_combo["values"] = names
            if names and not self.cred_select_var.get():
                self.cred_select_var.set(names[0])

    def _save_credential(self):
        name = self.cred_name_var.get().strip()
        ak = self.cred_ak_var.get().strip()
        sk = self.cred_sk_var.get().strip()
        region = self.cred_region_var.get().strip() or "us-east-1"
        if not name:
            messagebox.showwarning("Missing", "Please enter a name for this credential.")
            return
        if not ak or not sk:
            messagebox.showwarning("Missing", "Please enter both Access Key and Secret Key.")
            return
        # If editing an existing credential and the name changed, delete the old one
        if self._editing_cred_name and self._editing_cred_name != name:
            self.cred_store.delete(self._editing_cred_name)
        self.cred_store.add(name, ak, sk, region)
        self._editing_cred_name = None
        self._refresh_cred_list()
        self._clear_cred_form()
        self._log(f"Credential '{name}' saved")

    def _clear_cred_form(self):
        self.cred_name_var.set("")
        self.cred_ak_var.set("")
        self.cred_sk_var.set("")
        self.cred_region_var.set("us-east-1")
        self._editing_cred_name = None

    def _edit_credential(self):
        sel = self.cred_tree.selection()
        if not sel:
            messagebox.showinfo("Select", "Please select a credential to edit.")
            return
        name = self.cred_tree.item(sel[0])["values"][0]
        cred = self.cred_store.get(name)
        if not cred:
            return
        self._editing_cred_name = name  # remember original name for update
        self.cred_name_var.set(cred["name"])
        self.cred_ak_var.set(cred["access_key"])
        self.cred_sk_var.set(cred["secret_key"])
        self.cred_region_var.set(cred["region"])

    def _delete_credential(self):
        sel = self.cred_tree.selection()
        if not sel:
            messagebox.showinfo("Select", "Please select a credential to delete.")
            return
        name = self.cred_tree.item(sel[0])["values"][0]
        if messagebox.askyesno("Delete", f"Delete credential '{name}'?"):
            self.cred_store.delete(name)
            self._refresh_cred_list()
            self._log(f"Credential '{name}' deleted")

    # ===== Tab 2: Download (all-in-one, scrollable) =====
    def _build_download_tab(self):
        tab = ttk.Frame(self.notebook)
        self.notebook.add(tab, text="Download")

        # Scrollable canvas
        canvas = tk.Canvas(tab, highlightthickness=0)
        scrollbar = ttk.Scrollbar(tab, orient=tk.VERTICAL, command=canvas.yview)
        self.scroll_frame = ttk.Frame(canvas)

        self.scroll_frame.bind(
            "<Configure>",
            lambda _: canvas.configure(scrollregion=canvas.bbox("all"))
        )
        canvas.create_window((0, 0), window=self.scroll_frame, anchor=tk.NW)
        canvas.configure(yscrollcommand=scrollbar.set)

        canvas.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        scrollbar.pack(side=tk.RIGHT, fill=tk.Y)

        # Mousewheel scrolling
        def _on_mousewheel(event):
            canvas.yview_scroll(int(-1 * (event.delta / 120)), "units")
        canvas.bind_all("<MouseWheel>", _on_mousewheel)

        sf = self.scroll_frame  # shorthand

        # --- Section: Credential & Connection ---
        conn_frame = ttk.LabelFrame(sf, text="Connection", padding=10)
        conn_frame.pack(fill=tk.X, padx=10, pady=5)

        ttk.Label(conn_frame, text="Use Credential:").grid(row=0, column=0, sticky=tk.W, pady=3)
        self.cred_select_var = tk.StringVar()
        self.cred_select_combo = ttk.Combobox(conn_frame, textvariable=self.cred_select_var, state="readonly", width=30)
        self.cred_select_combo.grid(row=0, column=1, padx=5, pady=3, sticky=tk.W)
        names = self.cred_store.list_names()
        self.cred_select_combo["values"] = names
        if names:
            self.cred_select_var.set(names[0])

        ttk.Button(conn_frame, text="Connect", command=self._connect).grid(row=0, column=2, padx=5, pady=3)
        self.conn_status_label = ttk.Label(conn_frame, text="Not connected", foreground="red")
        self.conn_status_label.grid(row=0, column=3, padx=10, pady=3)

        # --- Section: Bucket ---
        bucket_frame = ttk.LabelFrame(sf, text="Bucket", padding=10)
        bucket_frame.pack(fill=tk.X, padx=10, pady=5)

        ttk.Label(bucket_frame, text="Bucket:").grid(row=0, column=0, sticky=tk.W)
        self.bucket_var = tk.StringVar()
        self.bucket_combo = ttk.Combobox(bucket_frame, textvariable=self.bucket_var, width=50)
        self.bucket_combo.grid(row=0, column=1, padx=5)
        self.bucket_combo.bind("<KeyRelease>", self._filter_buckets)
        self.bucket_combo.bind("<<ComboboxSelected>>", lambda _: self.bucket_combo.selection_clear())
        ttk.Button(bucket_frame, text="Refresh", command=self._refresh_buckets).grid(row=0, column=2, padx=5)

        # --- Section: File Type Filter ---
        ft_frame = ttk.LabelFrame(sf, text="File Type Filter", padding=10)
        ft_frame.pack(fill=tk.X, padx=10, pady=5)

        self.file_type_vars = {}
        common_types = ["jpg", "jpeg", "png", "bmp", "tiff", "webp", "gif"]
        for i, ft in enumerate(common_types):
            var = tk.BooleanVar(value=(ft in ("jpg", "jpeg", "png")))
            self.file_type_vars[ft] = var
            ttk.Checkbutton(ft_frame, text=ft.upper(), variable=var).grid(row=0, column=i, padx=5)

        ttk.Label(ft_frame, text="Custom ext:").grid(row=1, column=0, sticky=tk.W, pady=(5, 0))
        self.custom_ext_var = tk.StringVar()
        ttk.Entry(ft_frame, textvariable=self.custom_ext_var, width=20).grid(row=1, column=1, columnspan=2, sticky=tk.W, pady=(5, 0))
        ttk.Label(ft_frame, text="(comma-separated, e.g. svg,raw)").grid(row=1, column=3, columnspan=3, sticky=tk.W, pady=(5, 0))

        # --- Section: Filename Pattern ---
        name_frame = ttk.LabelFrame(sf, text="Filename Pattern (cross-folder search)", padding=10)
        name_frame.pack(fill=tk.X, padx=10, pady=5)

        ttk.Label(name_frame, text="Files starting with:").grid(row=0, column=0, sticky=tk.W)
        self.name_pattern_var = tk.StringVar()
        ttk.Entry(name_frame, textvariable=self.name_pattern_var, width=40).grid(row=0, column=1, padx=5)
        ttk.Label(name_frame, text="(leave empty for all files)").grid(row=0, column=2, sticky=tk.W)

        # --- Section: Download Limit ---
        count_frame = ttk.LabelFrame(sf, text="Download Limit", padding=10)
        count_frame.pack(fill=tk.X, padx=10, pady=5)

        ttk.Label(count_frame, text="Max images to download:").grid(row=0, column=0, sticky=tk.W)
        self.download_limit_var = tk.IntVar(value=100)
        ttk.Spinbox(count_frame, from_=1, to=100000, textvariable=self.download_limit_var, width=10).grid(row=0, column=1, padx=5, sticky=tk.W)

        # --- Section: Date Range ---
        date_frame = ttk.LabelFrame(sf, text="Date Range Filter", padding=10)
        date_frame.pack(fill=tk.X, padx=10, pady=5)

        ttk.Button(date_frame, text="Scan Bucket Dates", command=self._scan_dates).grid(row=0, column=0, padx=5)
        self.oldest_label = ttk.Label(date_frame, text="Oldest: --")
        self.oldest_label.grid(row=0, column=1, padx=10)
        self.newest_label = ttk.Label(date_frame, text="Newest: --")
        self.newest_label.grid(row=0, column=2, padx=10)

        ttk.Label(date_frame, text="From:").grid(row=1, column=0, sticky=tk.E, pady=5)
        self.date_start = DateEntry(date_frame, width=15, date_pattern="yyyy-mm-dd")
        self.date_start.grid(row=1, column=1, padx=5, pady=5, sticky=tk.W)

        ttk.Label(date_frame, text="To:").grid(row=1, column=2, sticky=tk.E, pady=5)
        self.date_end = DateEntry(date_frame, width=15, date_pattern="yyyy-mm-dd")
        self.date_end.grid(row=1, column=3, padx=5, pady=5, sticky=tk.W)

        self.use_date_filter = tk.BooleanVar(value=False)
        ttk.Checkbutton(date_frame, text="Enable date filter", variable=self.use_date_filter).grid(row=2, column=0, columnspan=2, sticky=tk.W)

        # --- Section: Download Folder ---
        folder_frame = ttk.LabelFrame(sf, text="Download Folder", padding=10)
        folder_frame.pack(fill=tk.X, padx=10, pady=5)

        ttk.Entry(folder_frame, textvariable=self.download_folder, width=60).grid(row=0, column=0, padx=5)
        ttk.Button(folder_frame, text="Browse...", command=self._browse_folder).grid(row=0, column=1, padx=5)

        # --- Download Now button ---
        ttk.Button(sf, text="Download Now", command=self._start_download).pack(pady=10)

        # --- Section: Auto Download ---
        auto_frame = ttk.LabelFrame(sf, text="Auto Download", padding=10)
        auto_frame.pack(fill=tk.X, padx=10, pady=5)

        ttk.Label(auto_frame, text="Images per cycle:").grid(row=0, column=0, sticky=tk.W, pady=3)
        self.auto_batch_var = tk.IntVar(value=50)
        ttk.Spinbox(auto_frame, from_=1, to=100000, textvariable=self.auto_batch_var, width=10).grid(row=0, column=1, padx=5, sticky=tk.W)

        ttk.Label(auto_frame, text="Interval - Hours:").grid(row=1, column=0, sticky=tk.W, pady=3)
        self.auto_hours_var = tk.IntVar(value=0)
        ttk.Spinbox(auto_frame, from_=0, to=24, textvariable=self.auto_hours_var, width=5).grid(row=1, column=1, padx=5, sticky=tk.W)

        ttk.Label(auto_frame, text="Minutes:").grid(row=1, column=2, sticky=tk.W, pady=3)
        self.auto_minutes_var = tk.IntVar(value=30)
        ttk.Spinbox(auto_frame, from_=0, to=59, textvariable=self.auto_minutes_var, width=5).grid(row=1, column=3, padx=5, sticky=tk.W)

        ttk.Label(auto_frame, text="Seconds:").grid(row=1, column=4, sticky=tk.W, pady=3)
        self.auto_seconds_var = tk.IntVar(value=0)
        ttk.Spinbox(auto_frame, from_=0, to=59, textvariable=self.auto_seconds_var, width=5).grid(row=1, column=5, padx=5, sticky=tk.W)

        # Auto control buttons
        auto_ctrl = ttk.Frame(auto_frame)
        auto_ctrl.grid(row=2, column=0, columnspan=6, pady=5)
        self.auto_start_btn = ttk.Button(auto_ctrl, text="Start Auto Download", command=self._start_auto)
        self.auto_start_btn.pack(side=tk.LEFT, padx=5)
        self.auto_stop_btn = ttk.Button(auto_ctrl, text="Stop", command=self._stop_auto, state="disabled")
        self.auto_stop_btn.pack(side=tk.LEFT, padx=5)

        self.auto_status_label = ttk.Label(auto_frame, text="Idle", font=("Segoe UI", 10, "bold"))
        self.auto_status_label.grid(row=3, column=0, columnspan=3, sticky=tk.W)
        self.countdown_label = ttk.Label(auto_frame, text="Next cycle: --")
        self.countdown_label.grid(row=3, column=3, columnspan=3, sticky=tk.W)

    # -----------------------------------------------------------------------
    # Connection
    # -----------------------------------------------------------------------
    def _connect(self):
        cred_name = self.cred_select_var.get()
        if not cred_name:
            messagebox.showwarning("No Credential", "Please select a credential or add one in the Credentials tab.")
            return

        cred = self.cred_store.get(cred_name)
        if not cred:
            messagebox.showerror("Error", f"Credential '{cred_name}' not found.")
            return

        self._log(f"Connecting with credential '{cred_name}'...")
        success, msg = self.s3.connect(cred["access_key"], cred["secret_key"], cred["region"])

        if success:
            self.conn_status_label.config(text=f"Connected ({cred_name})", foreground="green")
            self._log(msg)
            self._refresh_buckets()
        else:
            self.conn_status_label.config(text="Failed", foreground="red")
            self._log(msg)
            messagebox.showerror("Connection Failed", msg)

    def _refresh_buckets(self):
        buckets = self.s3.list_buckets()
        self.all_buckets = buckets
        self.bucket_combo["values"] = buckets
        if buckets:
            self.bucket_combo.current(0)
            self._log(f"Found {len(buckets)} bucket(s)")
        else:
            self._log("No buckets found or not connected")

    def _filter_buckets(self, _event=None):
        typed = self.bucket_var.get().lower()
        if not typed:
            self.bucket_combo["values"] = self.all_buckets
        else:
            filtered = [b for b in self.all_buckets if typed in b.lower()]
            self.bucket_combo["values"] = filtered
        self.bucket_combo.event_generate("<Down>")

    # -----------------------------------------------------------------------
    # Filters & Download
    # -----------------------------------------------------------------------
    def _browse_folder(self):
        folder = filedialog.askdirectory(title="Select Download Folder")
        if folder:
            self.download_folder.set(folder)

    def _scan_dates(self):
        bucket = self.bucket_var.get()
        if not bucket:
            messagebox.showwarning("No Bucket", "Please select a bucket first.")
            return
        self._log(f"Scanning dates in bucket '{bucket}'...")
        self.root.update()

        def _scan():
            oldest, newest = self.s3.get_date_range(bucket)
            self.msg_queue.put(("dates", (oldest, newest)))

        threading.Thread(target=_scan, daemon=True).start()

    def _get_selected_file_types(self):
        types = set()
        for ft, var in self.file_type_vars.items():
            if var.get():
                types.add(ft)
        custom = self.custom_ext_var.get().strip()
        if custom:
            for ext in custom.split(","):
                ext = ext.strip().lower().lstrip(".")
                if ext:
                    types.add(ext)
        return types if types else None

    def _start_download(self):
        if not self.s3.connected:
            messagebox.showwarning("Not Connected", "Please connect first.")
            return
        bucket = self.bucket_var.get()
        if not bucket:
            messagebox.showwarning("No Bucket", "Please select a bucket.")
            return
        threading.Thread(target=self._download_thread, args=(bucket,), daemon=True).start()

    def _download_thread(self, bucket):
        file_types = self._get_selected_file_types()
        name_pattern = self.name_pattern_var.get().strip()
        limit = self.download_limit_var.get()
        date_start = self.date_start.get_date() if self.use_date_filter.get() else None
        date_end = self.date_end.get_date() if self.use_date_filter.get() else None

        self.msg_queue.put(("log", f"Listing objects in '{bucket}' with filters..."))
        self.msg_queue.put(("progress", 0))

        objects = self.s3.list_objects(bucket, name_pattern, file_types, date_start, date_end)
        objects.sort(key=lambda x: x["LastModified"])

        if not objects:
            self.msg_queue.put(("log", "No matching objects found."))
            return

        self.msg_queue.put(("log", f"Found {len(objects)} matching objects. Will download up to {limit}..."))

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        subfolder = f"{bucket}_{timestamp}"
        base_dir = Path(self.download_folder.get()) / subfolder
        dl_base = Path(self.download_folder.get())

        downloaded = 0
        skipped = 0
        failed = 0

        for i, obj in enumerate(objects):
            if downloaded >= limit:
                break

            key = obj["Key"]
            filename = key.replace("/", "_")

            already_exists = False
            if dl_base.exists():
                for _ in dl_base.rglob(filename):
                    already_exists = True
                    break
            if already_exists:
                skipped += 1
                continue

            base_dir.mkdir(parents=True, exist_ok=True)

            local_path = str(base_dir / filename)
            success, msg = self.s3.download_file(bucket, key, local_path)
            if success:
                downloaded += 1
                self.msg_queue.put(("log", msg))
                self.msg_queue.put(("thumbnail", local_path))
            else:
                failed += 1
                self.msg_queue.put(("log", msg))

            progress = int(((i + 1) / len(objects)) * 100)
            self.msg_queue.put(("progress", progress))

        self.msg_queue.put(("progress", 100))
        self.msg_queue.put(("log", f"Done! Downloaded: {downloaded}, Skipped: {skipped}, Failed: {failed}"))
        if downloaded > 0:
            self.msg_queue.put(("log", f"Saved to: {base_dir}"))
        else:
            self.msg_queue.put(("log", "No new images to download."))

    # -----------------------------------------------------------------------
    # Auto Download
    # -----------------------------------------------------------------------
    def _start_auto(self):
        if not self.s3.connected:
            messagebox.showwarning("Not Connected", "Please connect first.")
            return
        if not self.bucket_var.get():
            messagebox.showwarning("No Bucket", "Please select a bucket first.")
            return

        hours = self.auto_hours_var.get()
        minutes = self.auto_minutes_var.get()
        seconds = self.auto_seconds_var.get()
        interval = hours * 3600 + minutes * 60 + seconds
        if interval < 10:
            messagebox.showwarning("Invalid Interval", "Interval must be at least 10 seconds.")
            return

        batch = self.auto_batch_var.get()
        self.auto_downloader.start(interval, batch)
        self.auto_start_btn.config(state="disabled")
        self.auto_stop_btn.config(state="normal")
        self._log(f"Auto-download started: {batch} images every {hours}h {minutes}m {seconds}s")

    def _stop_auto(self):
        self.auto_downloader.stop()
        self.auto_start_btn.config(state="normal")
        self.auto_stop_btn.config(state="disabled")
        self._log("Auto-download stopped")

    def _auto_download_cycle(self, batch_size):
        bucket = self.bucket_var.get()
        if not bucket:
            return

        file_types = self._get_selected_file_types()
        name_pattern = self.name_pattern_var.get().strip()
        date_start = self.date_start.get_date() if self.use_date_filter.get() else None
        date_end = self.date_end.get_date() if self.use_date_filter.get() else None

        objects = self.s3.list_objects(bucket, name_pattern, file_types, date_start, date_end)
        objects.sort(key=lambda x: x["LastModified"])

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        subfolder = f"{bucket}_{timestamp}"
        base_dir = Path(self.download_folder.get()) / subfolder
        dl_base = Path(self.download_folder.get())

        downloaded = 0
        skipped = 0

        for obj in objects:
            if downloaded >= batch_size:
                break

            key = obj["Key"]
            filename = key.replace("/", "_")

            already_exists = False
            if dl_base.exists():
                for _ in dl_base.rglob(filename):
                    already_exists = True
                    break
            if already_exists:
                skipped += 1
                continue

            base_dir.mkdir(parents=True, exist_ok=True)

            local_path = str(base_dir / filename)
            success, msg = self.s3.download_file(bucket, key, local_path)
            if success:
                downloaded += 1
            self.msg_queue.put(("log", msg))

        self.msg_queue.put(("log", f"Auto-cycle: Downloaded {downloaded}, Skipped {skipped}"))

    # -----------------------------------------------------------------------
    # Bottom Section
    # -----------------------------------------------------------------------
    def _build_bottom(self):
        bottom = ttk.Frame(self.root)
        bottom.pack(fill=tk.BOTH, expand=False, padx=5, pady=5)

        # Progress bar
        self.progress_var = tk.IntVar(value=0)
        self.progress_bar = ttk.Progressbar(bottom, variable=self.progress_var, maximum=100)
        self.progress_bar.pack(fill=tk.X, padx=5, pady=(0, 5))

        # Log area
        log_frame = ttk.LabelFrame(bottom, text="Log", padding=5)
        log_frame.pack(fill=tk.BOTH, expand=True)

        self.log_text = tk.Text(log_frame, height=8, state="disabled", wrap=tk.WORD)
        log_scroll = ttk.Scrollbar(log_frame, orient=tk.VERTICAL, command=self.log_text.yview)
        self.log_text.configure(yscrollcommand=log_scroll.set)
        self.log_text.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        log_scroll.pack(side=tk.RIGHT, fill=tk.Y)

        # Thumbnail preview
        thumb_frame = ttk.LabelFrame(bottom, text="Recent Downloads (Thumbnails)", padding=5)
        thumb_frame.pack(fill=tk.X, padx=5, pady=5)
        self.thumb_canvas = tk.Canvas(thumb_frame, height=80)
        self.thumb_canvas.pack(fill=tk.X)

        # Status bar
        self.status_var = tk.StringVar(value="Ready")
        status_bar = ttk.Label(self.root, textvariable=self.status_var, relief=tk.SUNKEN, anchor=tk.W)
        status_bar.pack(fill=tk.X, side=tk.BOTTOM)

    def _log(self, text):
        ts = datetime.now().strftime("%H:%M:%S")
        self.log_text.config(state="normal")
        self.log_text.insert(tk.END, f"[{ts}] {text}\n")
        self.log_text.see(tk.END)
        self.log_text.config(state="disabled")

    def _update_thumbnail(self, file_path):
        try:
            img = Image.open(file_path)
            img.thumbnail((70, 70))
            tk_img = ImageTk.PhotoImage(img)
            self.thumbnails.append(tk_img)
            if len(self.thumbnails) > 10:
                self.thumbnails = self.thumbnails[-10:]
                self.thumb_canvas.delete("all")
                for i, ti in enumerate(self.thumbnails):
                    self.thumb_canvas.create_image(5 + i * 80, 5, anchor=tk.NW, image=ti)
            else:
                x = 5 + (len(self.thumbnails) - 1) * 80
                self.thumb_canvas.create_image(x, 5, anchor=tk.NW, image=tk_img)
        except Exception:
            pass

    # -----------------------------------------------------------------------
    # Queue polling
    # -----------------------------------------------------------------------
    def _poll_queue(self):
        try:
            while True:
                msg_type, data = self.msg_queue.get_nowait()
                if msg_type == "log":
                    self._log(data)
                elif msg_type == "progress":
                    self.progress_var.set(data)
                elif msg_type == "thumbnail":
                    self._update_thumbnail(data)
                elif msg_type == "dates":
                    oldest, newest = data
                    if oldest:
                        self.oldest_label.config(text=f"Oldest: {oldest.strftime('%Y-%m-%d')}")
                        self.date_start.set_date(oldest.date())
                    else:
                        self.oldest_label.config(text="Oldest: (none)")
                    if newest:
                        self.newest_label.config(text=f"Newest: {newest.strftime('%Y-%m-%d')}")
                        self.date_end.set_date(newest.date())
                    else:
                        self.newest_label.config(text="Newest: (none)")
                    self._log("Date scan complete")
                elif msg_type == "countdown":
                    secs = data
                    m, s = divmod(secs, 60)
                    h, m = divmod(m, 60)
                    self.countdown_label.config(text=f"Next cycle in: {h:02d}:{m:02d}:{s:02d}")
                elif msg_type == "auto_status":
                    self.auto_status_label.config(text=data)
        except queue.Empty:
            pass
        self.root.after(100, self._poll_queue)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    root = tk.Tk()
    app = S3ImageDownloaderApp(root)
    root.mainloop()
