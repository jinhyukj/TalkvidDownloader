import argparse
import json
import os
import shutil
import subprocess
from collections import defaultdict
from pathlib import Path
from typing import Dict, List, Tuple


TARGET_FPS = 25
TARGET_FRAMES = 81


def get_video_id(url: str) -> str:
    if "watch?v=" in url:
        return url.split("watch?v=")[-1].split("&")[0]
    if "youtu.be/" in url:
        return url.split("youtu.be/")[-1].split("?")[0]
    if "/shorts/" in url:
        return url.split("/shorts/")[-1].split("?")[0]
    return url.split("/")[-1] or "unknown_id"


def load_items(input_json: str) -> List[dict]:
    with open(input_json, "r", encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, list):
        raise ValueError("Expected top-level JSON array")
    return data


def select_segments(items: List[dict], per_language: int) -> Tuple[List[dict], Dict[str, int], Dict[str, int]]:
    selected: List[dict] = []
    lang_video_best_item = {}
    lang_total_video_ids = defaultdict(set)

    for item in items:
        if not isinstance(item, dict):
            continue
        info = item.get("info") or {}
        if not isinstance(info, dict):
            continue

        lang = str(info.get("Language") or "Unknown").strip() or "Unknown"
        url = str(info.get("Video Link") or info.get("video_link") or "").strip()
        start = item.get("start-time") if "start-time" in item else item.get("start")
        end = item.get("end-time") if "end-time" in item else item.get("end")

        if not url:
            continue
        try:
            s = float(start)
            e = float(end)
        except (TypeError, ValueError):
            continue
        if e <= s:
            continue

        vid = get_video_id(url)
        lang_total_video_ids[lang].add(vid)
        width = int(item.get("width") or 0)
        height = int(item.get("height") or 0)
        area = width * height
        duration = e - s
        rank = (area, width, height, duration)

        key = (lang, vid)
        prev = lang_video_best_item.get(key)
        if prev is None or rank > prev["rank"]:
            lang_video_best_item[key] = {"item": item, "rank": rank}

    lang_ranked = defaultdict(list)
    for (lang, vid), payload in lang_video_best_item.items():
        area, width, height, duration = payload["rank"]
        lang_ranked[lang].append((area, width, height, duration, vid, payload["item"]))

    selected_counts = {}
    for lang, entries in lang_ranked.items():
        entries.sort(key=lambda x: (x[0], x[1], x[2], x[3], x[4]), reverse=True)
        if per_language > 0:
            entries = entries[:per_language]
        selected_counts[lang] = len(entries)
        for _, _, _, _, _, item in entries:
            selected.append(item)

    available_counts = {k: len(v) for k, v in lang_total_video_ids.items()}
    return selected, selected_counts, available_counts


def write_selected_json(path: str, items: List[dict]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(items, f, ensure_ascii=False, indent=2)


def run_downloader(script_dir: Path, selected_json: str, output_dir: str, args: argparse.Namespace) -> None:
    download_script = script_dir / "download_clips.py"
    cmd = [
        "python",
        str(download_script),
        "--input",
        selected_json,
        "--output",
        output_dir,
        "--workers",
        str(args.workers),
    ]

    if args.cookies:
        cmd.extend(["--cookies", args.cookies])
    if args.browser:
        cmd.extend(["--browser", args.browser])
    if args.proxy:
        cmd.extend(["--proxy", args.proxy])
    if args.extractor_args:
        cmd.extend(["--extractor_args", args.extractor_args])
    if args.live_progress:
        cmd.append("--live-progress")

    subprocess.run(cmd, check=True)


def normalize_videos(output_dir: str, target_fps: int, target_frames: int) -> Tuple[int, int]:
    ffmpeg = shutil.which("ffmpeg")
    if ffmpeg is None:
        raise RuntimeError("ffmpeg not found in PATH")

    video_root = Path(output_dir) / "videos"
    if not video_root.exists():
        return 0, 0

    ok = 0
    fail = 0
    for p in video_root.rglob("*.mp4"):
        if p.name.endswith(".mp4.part"):
            continue

        tmp = p.with_suffix(".tmp.mp4")
        cmd = [
            ffmpeg,
            "-hide_banner",
            "-loglevel",
            "error",
            "-y",
            "-i",
            str(p),
            "-vf",
            f"fps={target_fps},tpad=stop_mode=clone:stop_duration=10",
            "-frames:v",
            str(target_frames),
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            "-an",
            str(tmp),
        ]

        proc = subprocess.run(cmd)
        if proc.returncode != 0 or not tmp.exists() or tmp.stat().st_size == 0:
            if tmp.exists():
                tmp.unlink()
            fail += 1
            continue

        tmp.replace(p)
        ok += 1

    return ok, fail


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Select up to N videos per language, optionally download, then normalize to 25 FPS and 81 frames."
    )
    parser.add_argument("--input-json", required=True, help="Path to filtered_video_clips.json")
    parser.add_argument("--output-dir", required=True, help="Output directory for clips/logs")
    parser.add_argument("--per-language", type=int, default=30, help="Max unique videos per language")
    parser.add_argument(
        "--selected-json",
        default=None,
        help="Path to write selected subset JSON (default: <output-dir>/selected_by_language.json)",
    )

    parser.add_argument("--download", action="store_true", help="Run download_clips.py on the selected subset")
    parser.add_argument("--normalize", action="store_true", help="Normalize downloaded clips to 25 FPS, 81 frames")

    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--cookies", default=None)
    parser.add_argument(
        "--browser",
        choices=["edge", "chrome", "firefox", "chromium", "brave", "vivaldi", "opera"],
        default=None,
    )
    parser.add_argument("--proxy", default=None)
    parser.add_argument("--extractor_args", default=None)
    parser.add_argument("--live-progress", action="store_true")

    return parser.parse_args()


def main() -> None:
    args = parse_args()
    script_dir = Path(__file__).resolve().parent

    items = load_items(args.input_json)
    selected, selected_counts, available_counts = select_segments(items, args.per_language)

    selected_json = args.selected_json or os.path.join(args.output_dir, "selected_by_language.json")
    write_selected_json(selected_json, selected)

    print(f"Total source rows: {len(items)}")
    print(f"Selected rows: {len(selected)}")
    print(f"Selected subset JSON: {selected_json}")

    langs = sorted(available_counts.keys())
    print("Language summary (selected / available unique videos):")
    for lang in langs:
        sel = selected_counts.get(lang, 0)
        avail = available_counts.get(lang, 0)
        print(f"  {lang}: {sel} / {avail}")

    if args.download:
        run_downloader(script_dir, selected_json, args.output_dir, args)

    if args.normalize:
        ok, fail = normalize_videos(args.output_dir, TARGET_FPS, TARGET_FRAMES)
        print(f"Normalized videos: {ok}, failed: {fail}")


if __name__ == "__main__":
    main()
