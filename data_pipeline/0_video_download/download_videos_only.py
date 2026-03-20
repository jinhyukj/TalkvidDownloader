import argparse
import json
import math
import os
import shutil
import subprocess
import sys
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor, as_completed
from datetime import datetime
from typing import Dict, Generator, List, Optional, Tuple

from rich.progress import (
    BarColumn,
    Progress,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
)  # type: ignore


"""
python /home/work/.local/TalkVid/data_pipeline/0_video_download/download_videos_only.py \
  --input /home/work/.local/TalkVid/TalkVid_Data/data/filtered_video_clips.json \
  --output /home/work/.local/TalkVid/TalkVid_Data/videos_output \
  --workers 6 \
  --cookies /home/work/.local/TalkVid/data_pipeline/0_video_download/cookies.txt
"""


def get_video_id(url: str) -> str:
    if "watch?v=" in url:
        return url.split("watch?v=")[-1].split("&")[0]
    if "youtu.be/" in url:
        return url.split("youtu.be/")[-1].split("?")[0]
    if "/shorts/" in url:
        return url.split("/shorts/")[-1].split("?")[0]
    return url.split("/")[-1] or "unknown_id"


def find_executable(candidates: List[str]) -> Optional[str]:
    for candidate in candidates:
        if shutil.which(candidate):
            return candidate
        if os.path.isfile(candidate):
            return candidate
    return None


def seconds_to_time_string(seconds_value: float) -> str:
    if seconds_value < 0:
        seconds_value = 0.0
    ms = math.floor(seconds_value * 1000 + 1e-6)
    hours, rem = divmod(ms, 3600_000)
    minutes, ms = divmod(rem, 60_000)
    seconds, ms = divmod(ms, 1000)
    if ms == 0:
        return f"{hours:02d}:{minutes:02d}:{seconds:02d}"
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}.{ms:03d}"


def get_yt_dlp_base_cmd(
    cookies_path: Optional[str],
    browser: Optional[str],
    proxy: Optional[str] = None,
    js_runtimes: Optional[str] = None,
    remote_components: Optional[str] = None,
) -> Tuple[Optional[List[str]], Optional[str]]:
    try:
        import importlib.util

        if importlib.util.find_spec("yt_dlp") is not None:
            base_cmd = [sys.executable, "-m", "yt_dlp"]
        else:
            raise ImportError
    except Exception:
        yt_dlp_candidates = [
            os.path.join(os.getcwd(), "yt-dlp_x86.exe"),
            os.path.join(os.getcwd(), "yt-dlp.exe"),
            "yt-dlp",
        ]
        yt_dlp_path = find_executable(yt_dlp_candidates)
        if yt_dlp_path is None:
            return None, "yt-dlp not found. Install with: python -m pip install --user -U yt-dlp"
        base_cmd = [yt_dlp_path]

    if browser:
        base_cmd = [*base_cmd, "--cookies-from-browser", browser]
    elif cookies_path and os.path.exists(cookies_path):
        base_cmd = [*base_cmd, "--cookies", cookies_path]

    if proxy:
        base_cmd = [*base_cmd, "--proxy", proxy]
    if js_runtimes:
        base_cmd = [*base_cmd, "--js-runtimes", js_runtimes]
    if remote_components:
        base_cmd = [*base_cmd, "--remote-components", remote_components]

    base_cmd = [*base_cmd, "-4", "--ignore-config"]
    return base_cmd, None


def iter_segments_from_big_json(
    input_json_path: str,
) -> Generator[Tuple[str, float, float], None, None]:
    with open(input_json_path, "r", encoding="utf-8") as f:
        items = json.load(f)

    if not isinstance(items, list):
        raise ValueError("Expected JSON top-level array (list)")

    for item in items:
        if not isinstance(item, dict):
            continue

        info_dict = item.get("info", {})
        url = info_dict.get("Video Link") or info_dict.get("video_link")
        start_val = item.get("start-time") or item.get("start")
        end_val = item.get("end-time") or item.get("end")

        if url is None or start_val is None or end_val is None:
            continue

        try:
            start_f = float(start_val)
            end_f = float(end_val)
        except (TypeError, ValueError):
            continue

        if end_f > start_f:
            yield (url, start_f, end_f)


def is_clip_already_downloaded(video_id: str, start: float, end: float, output_dir: str) -> bool:
    expected = f"{video_id}_{start:.3f}_{end:.3f}.mp4"
    path = os.path.join(output_dir, expected)
    return os.path.exists(path) and os.path.getsize(path) > 0


def run_yt_dlp_multi_sections(
    url: str,
    segments: List[Tuple[float, float]],
    output_dir: str,
    cookies_path: Optional[str] = None,
    browser: Optional[str] = None,
    proxy: Optional[str] = None,
    js_runtimes: Optional[str] = None,
    remote_components: Optional[str] = None,
    extractor_args: Optional[str] = None,
) -> Tuple[int, str]:
    base_cmd, err = get_yt_dlp_base_cmd(cookies_path, browser, proxy, js_runtimes, remote_components)
    if base_cmd is None:
        return 1, err or "Unable to locate yt-dlp"

    video_id = get_video_id(url)

    section_args: List[str] = []
    for (s, e) in segments:
        if e <= s:
            continue
        s_str = seconds_to_time_string(s)
        e_str = seconds_to_time_string(e)
        section_args.extend(["--download-sections", f"*{s_str}-{e_str}"])

    if not section_args:
        return 1, "No valid segments for this URL"

    # Flat output: all mp4s go directly into output_dir
    # Use video_id + section start/end as filename to avoid collisions
    output_template = os.path.join(
        output_dir,
        "%(id)s_%(section_start).3f_%(section_end).3f.%(ext)s",
    )

    cmd: List[str] = [
        *base_cmd,
        "--no-playlist",
        "--retries", "10",
        "--fragment-retries", "10",
        "--concurrent-fragments", "8",
        "-N", "4",
        "--no-warnings",
        "--restrict-filenames",
        "--no-continue", "--no-overwrites",
        "--force-keyframes-at-cuts",
        "--downloader", "native",
        *(["--downloader-args", f"ffmpeg:-http_proxy {proxy}"] if proxy else []),
        "--no-write-subs",
        "--no-write-auto-subs",
        "--no-write-description",
        "--no-write-info-json",
        "--no-write-comments",
        "--no-write-thumbnail",
        "-o", output_template,
        "-f", "bestvideo[ext=mp4]+bestaudio[ext=m4a]/best[ext=mp4]/best",
        "--merge-output-format", "mp4",
    ]

    if extractor_args:
        cmd.extend(["--extractor-args", extractor_args])

    cmd.extend(section_args)
    cmd.append(url)

    # Set proxy env vars so ffmpeg also routes through the proxy
    env = os.environ.copy()
    if proxy:
        env["ALL_PROXY"] = proxy
        env["HTTP_PROXY"] = proxy
        env["HTTPS_PROXY"] = proxy

    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", env=env)
        if proc.returncode == 0:
            return 0, proc.stdout.strip()
        err_msg = proc.stderr.strip() or proc.stdout.strip()
        # Fallback for format unavailability
        if "Requested format is not available" in err_msg:
            fallback_cmd = [
                *base_cmd,
                "--no-playlist",
                "--retries", "10",
                "--fragment-retries", "10",
                "--concurrent-fragments", "8",
                "-N", "4",
                "--no-warnings",
                "--restrict-filenames",
                "-c", "--no-overwrites",
                "--force-keyframes-at-cuts",
                "--downloader", "native",
                *(["--downloader-args", f"ffmpeg:-http_proxy {proxy}"] if proxy else []),
                "--no-write-subs",
                "--no-write-auto-subs",
                "--no-write-description",
                "--no-write-info-json",
                "--no-write-comments",
                "--no-write-thumbnail",
                "-o", output_template,
                "-f", "bestvideo[ext=mp4][vcodec!=none]+bestaudio[ext=m4a]/best[ext=mp4][vcodec!=none]",
                "--remux-video", "mp4",
            ]
            if extractor_args:
                fallback_cmd.extend(["--extractor-args", extractor_args])
            fallback_cmd.extend(section_args)
            fallback_cmd.append(url)
            proc2 = subprocess.run(fallback_cmd, capture_output=True, text=True, encoding="utf-8", env=env)
            if proc2.returncode == 0:
                return 0, proc2.stdout.strip()
            return proc2.returncode, proc2.stderr.strip() or proc2.stdout.strip()
        return proc.returncode, err_msg
    except Exception as exc:
        return 1, f"yt-dlp failed: {exc}"


def download_all(
    input_json_path: str,
    output_dir: str,
    cookies_path: Optional[str],
    browser: Optional[str],
    proxy: Optional[str],
    js_runtimes: Optional[str],
    remote_components: Optional[str],
    extractor_args: Optional[str],
    limit: Optional[int],
    workers: int,
) -> None:
    os.makedirs(output_dir, exist_ok=True)

    url2segments: Dict[str, List[Tuple[float, float]]] = defaultdict(list)
    count = 0
    total_segments = 0
    skipped_existing = 0

    for (url, start, end) in iter_segments_from_big_json(input_json_path):
        total_segments += 1
        if limit is not None and count >= limit:
            break

        video_id = get_video_id(url)
        if is_clip_already_downloaded(video_id, start, end, output_dir):
            skipped_existing += 1
            continue

        url2segments[url].append((start, end))
        count += 1

    print(f"Total segments in JSON: {total_segments}")
    print(f"Skipped (already exist): {skipped_existing}")
    print(f"Segments to download: {count}")

    if not url2segments:
        print("Nothing to download.")
        return

    progress = Progress(
        TextColumn("{task.description}"),
        BarColumn(),
        "[progress.percentage]{task.percentage:>3.0f}%",
        TimeElapsedColumn(),
        TimeRemainingColumn(),
    )
    progress.__enter__()
    task_urls = progress.add_task("URLs", total=len(url2segments))
    task_segments = progress.add_task("Segments", total=count)

    failed_count = 0
    run_stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    failed_log_file = os.path.join(output_dir, f"failed_urls_{run_stamp}.txt")

    with ProcessPoolExecutor(max_workers=max(1, workers)) as executor:
        futures_map = {}
        for url, segs in url2segments.items():
            segs = sorted(set(segs))
            future = executor.submit(
                run_yt_dlp_multi_sections,
                url, segs, output_dir, cookies_path, browser, proxy, js_runtimes, remote_components, extractor_args,
            )
            futures_map[future] = (url, segs)

        for fut in as_completed(futures_map):
            url0, segs0 = futures_map[fut]
            progress.update(task_urls, advance=1)
            progress.update(task_segments, advance=len(segs0))
            try:
                rc, msg = fut.result()
            except Exception as exc:
                rc, msg = 1, str(exc)

            if rc != 0:
                failed_count += 1
                print(f"[FAIL] {url0} | {msg[:200]}")
                with open(failed_log_file, "a", encoding="utf-8") as f:
                    for (s, e) in segs0:
                        f.write(f"{url0}\t{s:.3f}\t{e:.3f}\t{msg}\n")

    progress.__exit__(None, None, None)
    print(f"\nDone. Failed URLs: {failed_count}/{len(url2segments)}")
    if failed_count > 0:
        print(f"See: {failed_log_file}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download video clips as flat mp4 files. No probing, no skipping unavailable videos."
    )
    parser.add_argument("--input", type=str, required=True, help="Path to JSON file with clip segments.")
    parser.add_argument("--output", type=str, required=True, help="Directory for output mp4 files (flat).")
    parser.add_argument("--limit", type=int, default=None, help="Max segments to download (for testing).")
    parser.add_argument("--workers", type=int, default=4, help="Concurrent download workers.")
    parser.add_argument("--cookies", type=str, default=None, help="Path to cookies.txt.")
    parser.add_argument(
        "--browser", type=str, default=None,
        choices=["edge", "chrome", "firefox", "chromium", "brave", "vivaldi", "opera"],
        help="Use browser cookies instead of cookies.txt.",
    )
    parser.add_argument(
        "--proxy", type=str, default=None,
        help="Proxy URL for yt-dlp, e.g. socks5://user:pass@host:port",
    )
    parser.add_argument(
        "--js-runtimes", type=str, default="node",
        help="JS runtimes for yt-dlp (default: node).",
    )
    parser.add_argument(
        "--remote-components", type=str, default="ejs:github",
        help="Remote components for yt-dlp (default: ejs:github).",
    )
    parser.add_argument("--extractor_args", type=str, default=None, help="yt-dlp --extractor-args value.")
    return parser.parse_args()


def main() -> None:
    if not shutil.which("ffmpeg"):
        raise RuntimeError("ffmpeg not found.")
    args = parse_args()
    print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Starting downloads")

    download_all(
        input_json_path=args.input,
        output_dir=args.output,
        cookies_path=args.cookies,
        browser=args.browser,
        proxy=args.proxy,
        js_runtimes=args.js_runtimes,
        remote_components=args.remote_components,
        extractor_args=args.extractor_args,
        limit=args.limit,
        workers=args.workers,
    )


if __name__ == "__main__":
    main()
