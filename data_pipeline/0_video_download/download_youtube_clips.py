import argparse
import glob
import json
import math
import os
import re
import shutil
import subprocess
import sys
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from typing import Dict, Generator, List, Optional, Tuple

from rich.progress import (
    BarColumn,
    Progress,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
)  # type: ignore


"""
python /home/work/.local/TalkVid/data_pipeline/0_video_download/download_youtube_clips.py \
  --input /home/work/.local/TalkVid/TalkVid_Data/data/filtered_video_clips.json \
  --output /home/work/.local/TalkVid/TalkVid_Data/results \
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


def is_youtube_url(url: str) -> bool:
    url_l = url.lower()
    return any(
        host in url_l
        for host in [
            "youtube.com/",
            "youtu.be/",
            "m.youtube.com/",
            "music.youtube.com/",
            "gaming.youtube.com/",
        ]
    )


def find_executable(candidates: List[str]) -> Optional[str]:
    for candidate in candidates:
        if shutil.which(candidate):
            return candidate
        if os.path.isfile(candidate):
            return candidate
    return None


def safe_mkdir(path: str) -> None:
    if not path:
        return
    os.makedirs(path, exist_ok=True)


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
    cookies_path: Optional[str], browser: Optional[str]
) -> Tuple[Optional[List[str]], Optional[str]]:
    try:
        import importlib.util  # noqa: F401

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

    base_cmd = [*base_cmd, "-4", "--ignore-config"]
    return base_cmd, None


def iter_segments_from_big_json(
    input_json_path: str,
) -> Generator[Tuple[str, float, float], None, None]:
    with open(input_json_path, "r", encoding="utf-8") as f:
        try:
            items = json.load(f)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Unable to parse JSON file: {input_json_path} | {exc}") from exc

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


def segment_key(start: float, end: float) -> str:
    return f"{start:.3f}-{end:.3f}"


def load_video_log(log_file: str, video_id: str, url: str) -> Dict:
    if os.path.exists(log_file):
        try:
            with open(log_file, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                data.setdefault("video_id", video_id)
                data.setdefault("source_url", url)
                data.setdefault("segments", {})
                return data
        except json.JSONDecodeError:
            pass
    return {
        "video_id": video_id,
        "source_url": url,
        "segments": {},
        "updated_at": "",
    }


def save_video_log(log_file: str, data: Dict) -> None:
    data["updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with open(log_file, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def is_segment_downloaded(
    url: str, start: float, end: float, output_dir: str
) -> bool:
    video_id = get_video_id(url)
    log_file = os.path.join(output_dir, "json_logs", f"{video_id}.json")
    if not os.path.exists(log_file):
        return False

    try:
        with open(log_file, "r", encoding="utf-8") as f:
            log_data = json.load(f)
    except json.JSONDecodeError:
        return False

    segs = log_data.get("segments", {})
    key = segment_key(start, end)
    entry = segs.get(key, {})
    if entry.get("status") != "success":
        return False

    video_file = entry.get("video_clip_file") or ""
    if video_file and os.path.exists(video_file) and os.path.getsize(video_file) > 0:
        return True

    video_id = get_video_id(url)
    migrated_dir = os.path.join(output_dir, "videos", video_id)
    pattern = os.path.join(
        migrated_dir,
        f"{video_id}_*_{start:.3f}_{end:.3f}.*",
    )
    matches = [p for p in glob.glob(pattern) if os.path.getsize(p) > 0]
    return bool(matches)


def run_yt_dlp_multi_sections(
    url: str,
    segments: List[Tuple[float, float]],
    output_dir: str,
    cookies_path: Optional[str] = None,
    browser: Optional[str] = None,
    extractor_args: Optional[str] = None,
    strict_cuts: bool = True,
) -> Tuple[int, str]:
    safe_mkdir(output_dir)
    base_cmd, err = get_yt_dlp_base_cmd(cookies_path, browser)
    if base_cmd is None:
        return 1, err or "Unable to locate yt-dlp"

    video_id = get_video_id(url)
    video_output_dir = os.path.join(output_dir, "videos", video_id)
    safe_mkdir(video_output_dir)

    section_args: List[str] = []
    for (s, e) in segments:
        if e <= s:
            continue
        s_str = seconds_to_time_string(s)
        e_str = seconds_to_time_string(e)
        section_args.extend(["--download-sections", f"*{s_str}-{e_str}"])

    if not section_args:
        return 1, "No valid segments for this URL"

    output_template = os.path.join(
        video_output_dir,
        "%(id)s_%(section_number)03d_%(section_start).3f_%(section_end).3f.%(ext)s",
    )

    cmd: List[str] = [
        *base_cmd,
        "-4",
        "--ignore-config",
        "--no-playlist",
        "--retries",
        "10",
        "--fragment-retries",
        "10",
        "--concurrent-fragments",
        "8",
        "-N",
        "4",
        "--no-warnings",
        "--restrict-filenames",
        "--no-continue",
        "--no-overwrites",
        "--print",
        "after_move:filepath",
        "--write-subs",
        "--write-auto-subs",
        "--write-description",
        "--extract-audio",
        "--audio-format",
        "m4a",
        "--audio-quality",
        "0",
        "--keep-video",
        "--no-keep-fragments",
        "--clean-info-json",
        "-o",
        output_template,
        "-f",
        "bestvideo[ext=mp4]+bestaudio[ext=m4a]/best[ext=mp4]/best",
        "--merge-output-format",
        "mp4",
    ]
    if strict_cuts:
        cmd.append("--force-keyframes-at-cuts")
    if extractor_args:
        cmd.extend(["--extractor-args", extractor_args])

    cmd.extend(section_args)
    cmd.append(url)

    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8")
        if proc.returncode == 0:
            return 0, proc.stdout.strip()
        err_msg = proc.stderr.strip() or proc.stdout.strip()
        if "Requested format is not available" in err_msg:
            fallback_cmd = [
                *base_cmd,
                "-4",
                "--ignore-config",
                "--no-playlist",
                "--retries",
                "10",
                "--fragment-retries",
                "10",
                "--concurrent-fragments",
                "8",
                "-N",
                "4",
                "--no-warnings",
                "--restrict-filenames",
                "-c",
                "--no-overwrites",
                "--print",
                "after_move:filepath",
                "--write-subs",
                "--write-auto-subs",
                "--write-description",
                "--extract-audio",
                "--audio-format",
                "m4a",
                "--keep-video",
                "-o",
                output_template,
                "-f",
                "bestvideo[ext=mp4][vcodec!=none]+bestaudio[ext=m4a]/best[ext=mp4][vcodec!=none]",
                "--remux-video",
                "mp4",
            ]
            if strict_cuts:
                fallback_cmd.append("--force-keyframes-at-cuts")
            if extractor_args:
                fallback_cmd.extend(["--extractor-args", extractor_args])
            fallback_cmd.extend(section_args)
            fallback_cmd.append(url)
            proc2 = subprocess.run(
                fallback_cmd, capture_output=True, text=True, encoding="utf-8"
            )
            if proc2.returncode == 0:
                return 0, proc2.stdout.strip()
            return proc2.returncode, proc2.stderr.strip() or proc2.stdout.strip()
        return proc.returncode, err_msg
    except Exception as exc:  # noqa: BLE001
        return 1, f"yt-dlp failed: {exc}"


def probe_url_availability(
    url: str,
    cookies_path: Optional[str],
    browser: Optional[str],
    extractor_args: Optional[str] = None,
) -> Tuple[bool, str]:
    base_cmd, err = get_yt_dlp_base_cmd(cookies_path, browser)
    if base_cmd is None:
        return False, err or "yt-dlp not found"

    cmd: List[str] = [
        *base_cmd,
        "-s",
        "--no-warnings",
        "-O",
        "%(id)s",
        url,
    ]
    if extractor_args:
        cmd.extend(["--extractor-args", extractor_args])
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True)
        if proc.returncode == 0 and proc.stdout.strip():
            return True, proc.stdout.strip()
        msg = (proc.stderr or proc.stdout or "unknown error").strip()
        return False, msg
    except Exception as exc:  # noqa: BLE001
        return False, f"probe failed: {exc}"


def _match_segment_from_name(name: str) -> Optional[Tuple[float, float]]:
    m = re.search(r"_(\d+\.\d+)_(\d+\.\d+)\.", name)
    if m:
        return float(m.group(1)), float(m.group(2))
    return None


def parse_ytdlp_output(
    output: str,
    segments: List[Tuple[float, float]],
    video_id: str,
    video_output_dir: str,
) -> Dict[Tuple[float, float], Dict]:
    files_from_stdout = [line.strip() for line in output.splitlines() if line.strip()]

    description_file: str = ""
    subtitle_files: List[str] = []
    clip_files: Dict[Tuple[float, float], List[str]] = defaultdict(list)

    for raw in files_from_stdout:
        possible_path = raw.split(": ")[-1].strip()
        path = Path(possible_path)
        if not path.exists():
            continue

        if path.name.endswith(".description"):
            description_file = str(path)
        elif path.suffix.lower() in {".vtt", ".srt", ".ass"}:
            subtitle_files.append(str(path))
        elif path.suffix.lower() in {".mp4", ".m4a", ".webm", ".mkv"}:
            seg_match = _match_segment_from_name(path.name)
            if seg_match:
                closest_seg = min(
                    segments, key=lambda s: abs(s[0] - seg_match[0]) + abs(s[1] - seg_match[1])
                )
                clip_files[closest_seg].append(str(path))

    try:
        for file_name in os.listdir(video_output_dir):
            file_path = os.path.join(video_output_dir, file_name)
            path = Path(file_path)
            if path.name.endswith(".description") and not description_file:
                description_file = file_path
            elif path.suffix.lower() in {".vtt", ".srt", ".ass"} and file_path not in subtitle_files:
                subtitle_files.append(file_path)
            elif path.suffix.lower() in {".mp4", ".m4a", ".webm", ".mkv"}:
                seg_match = _match_segment_from_name(path.name)
                if seg_match:
                    closest_seg = min(
                        segments, key=lambda s: abs(s[0] - seg_match[0]) + abs(s[1] - seg_match[1])
                    )
                    if file_path not in clip_files[closest_seg]:
                        clip_files[closest_seg].append(file_path)
    except FileNotFoundError:
        pass

    results: Dict[Tuple[float, float], Dict] = {}
    for seg in segments:
        file_list = clip_files.get(seg, [])
        video_file = next((f for f in file_list if f.endswith((".mp4", ".mkv", ".webm"))), "")
        audio_file = next((f for f in file_list if f.endswith(".m4a")), "")
        results[seg] = {
            "video_clip_file": video_file,
            "audio_clip_file": audio_file,
            "description_file": description_file,
            "subtitle_files": subtitle_files,
        }

    return results


def download_with_ytdlp(
    input_json_path: str,
    output_dir: str,
    cookies_path: Optional[str],
    browser: Optional[str],
    extractor_args: Optional[str],
    limit: Optional[int],
    workers: int,
) -> None:
    url2segments: Dict[str, List[Tuple[float, float]]] = defaultdict(list)

    count = 0
    total_segments = 0
    skipped_due_to_log = 0
    skipped_non_youtube = 0

    json_logs_dir = os.path.join(output_dir, "json_logs")
    safe_mkdir(json_logs_dir)

    for (url, start, end) in iter_segments_from_big_json(input_json_path):
        total_segments += 1
        if limit is not None and limit >= 0 and count >= limit:
            break

        if not is_youtube_url(url):
            skipped_non_youtube += 1
            continue

        if is_segment_downloaded(url, start, end, output_dir):
            skipped_due_to_log += 1
            continue

        if end > start:
            url2segments[url].append((start, end))
            count += 1

    print(f"Total segments found: {total_segments}")
    print(f"Skipped (non-YouTube): {skipped_non_youtube}")
    print(f"Skipped (already downloaded): {skipped_due_to_log}")
    print(f"Segments to download: {count}")

    if not url2segments:
        print("No new YouTube segments to download.")
        return

    safe_mkdir(output_dir)
    logs_dir = os.path.join(output_dir, "logs")
    safe_mkdir(logs_dir)
    run_stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    run_logs_dir = os.path.join(logs_dir, run_stamp)
    safe_mkdir(run_logs_dir)
    failed_urls_file = os.path.join(run_logs_dir, "failed_urls.txt")
    failed_segments_file = os.path.join(run_logs_dir, "failed_segments.txt")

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

    tasks = []
    with ProcessPoolExecutor(max_workers=max(1, workers)) as executor:
        futures_map = {}
        for url, segs in url2segments.items():
            ok, reason = probe_url_availability(url, cookies_path, browser, extractor_args)
            if not ok:
                with open(failed_urls_file, "a", encoding="utf-8") as furl:
                    furl.write(f"{url}\t{reason}\n")
                with open(failed_segments_file, "a", encoding="utf-8") as fseg:
                    for (s, e) in segs:
                        fseg.write(f"SKIP\t{url}\t{s:.3f}\t{e:.3f}\t{reason}\n")

                video_id = get_video_id(url)
                log_file = os.path.join(json_logs_dir, f"{video_id}.json")
                log_data = load_video_log(log_file, video_id, url)
                for (s, e) in segs:
                    log_data["segments"][segment_key(s, e)] = {
                        "start_time": s,
                        "end_time": e,
                        "status": "skip",
                        "error": reason,
                        "download_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    }
                save_video_log(log_file, log_data)

                progress.update(task_urls, advance=1)
                progress.update(task_segments, advance=len(segs))
                continue

            segs = sorted(set(segs))
            future = executor.submit(
                run_yt_dlp_multi_sections,
                url,
                segs,
                output_dir,
                cookies_path,
                browser,
                extractor_args,
                True,
            )
            futures_map[future] = (url, segs)

        for fut in as_completed(futures_map):
            url0, segs0 = futures_map[fut]
            progress.update(task_urls, advance=1)
            progress.update(task_segments, advance=len(segs0))
            video_id = get_video_id(url0)
            try:
                rc, msg = fut.result()
            except Exception as exc:
                rc, msg = 1, f"Task failed with exception: {exc}"

            log_file = os.path.join(json_logs_dir, f"{video_id}.json")
            log_data = load_video_log(log_file, video_id, url0)

            if rc != 0:
                with open(failed_segments_file, "a", encoding="utf-8") as fseg:
                    for (s, e) in segs0:
                        fseg.write(f"FAIL\t{url0}\t{s:.3f}\t{e:.3f}\t{msg}\n")
                        log_data["segments"][segment_key(s, e)] = {
                            "start_time": s,
                            "end_time": e,
                            "status": "fail",
                            "error": msg,
                            "download_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                        }
                save_video_log(log_file, log_data)
                continue

            parsed_results = parse_ytdlp_output(
                msg,
                segs0,
                video_id,
                os.path.join(output_dir, "videos", video_id),
            )

            for seg_tuple, files_info in parsed_results.items():
                start, end = seg_tuple
                log_data["segments"][segment_key(start, end)] = {
                    "start_time": start,
                    "end_time": end,
                    **files_info,
                    "status": "success",
                    "error": "",
                    "download_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                }

            failed_segs = [s for s in segs0 if s not in parsed_results]
            if failed_segs:
                with open(failed_segments_file, "a", encoding="utf-8") as fseg:
                    for (s, e) in failed_segs:
                        fseg.write(
                            f"FAIL\t{url0}\t{s:.3f}\t{e:.3f}\tNo output file generated\n"
                        )
                        log_data["segments"][segment_key(s, e)] = {
                            "start_time": s,
                            "end_time": e,
                            "status": "fail",
                            "error": "No output file generated",
                            "download_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                        }

            save_video_log(log_file, log_data)

        progress.__exit__(None, None, None)


def ensure_ffmpeg() -> None:
    if not shutil.which("ffmpeg"):
        raise RuntimeError("ffmpeg not found. Install ffmpeg for yt-dlp section cutting.")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download YouTube clips from a large JSON file using yt-dlp sections."
    )
    parser.add_argument(
        "--input",
        type=str,
        default=os.path.join(os.getcwd(), "filtered_video_clips.json"),
        help="Path to JSON file containing 'Video Link', 'start-time', 'end-time' fields.",
    )
    parser.add_argument(
        "--output",
        type=str,
        default=os.path.join(os.getcwd(), "clips_output"),
        help="Directory to store downloaded clips, logs, and json_logs.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Process at most this many clip segments (for testing).",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=4,
        help="Concurrent workers for yt-dlp downloads.",
    )
    parser.add_argument(
        "--cookies",
        type=str,
        default=os.path.join(os.getcwd(), "cookies.txt"),
        help="Path to cookies.txt to pass to yt-dlp if present.",
    )
    parser.add_argument(
        "--browser",
        type=str,
        choices=["edge", "chrome", "firefox", "chromium", "brave", "vivaldi", "opera"],
        default=None,
        help="Use --cookies-from-browser <browser> for YouTube auth.",
    )
    parser.add_argument(
        "--extractor_args",
        type=str,
        default=None,
        help="Pass through to yt-dlp --extractor-args, e.g. 'youtube:player_client=android'",
    )
    return parser.parse_args()


def main() -> None:
    ensure_ffmpeg()
    args = parse_args()
    print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Start downloading with yt-dlp")

    download_with_ytdlp(
        input_json_path=args.input,
        output_dir=args.output,
        cookies_path=args.cookies if os.path.exists(args.cookies) else None,
        browser=args.browser,
        extractor_args=args.extractor_args,
        limit=args.limit,
        workers=args.workers,
    )
    print("YouTube clip downloads completed.")


if __name__ == "__main__":
    main()
