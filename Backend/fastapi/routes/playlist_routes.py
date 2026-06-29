import re
from fastapi import APIRouter, Response, HTTPException
from Backend import db
from Backend.helper.settings_manager import SettingsManager

router = APIRouter(tags=["Playlist"])

# Fixed, non-gating token used for public stream links (see security/tokens.py —
# verify_token is permissive, so any value works; we use "public" for clean URLs).
PUBLIC_TOKEN = "public"


def _stream_base() -> str:
    """Host used to build /dl links. Prefer the dedicated STREAM_URL
    (Cloudflare-bypass host) and fall back to base_url."""
    s = SettingsManager.current()
    stream_url = (getattr(s, "stream_url", "") or "").rstrip("/")
    return stream_url or s.base_url


def get_part_number(filename: str) -> int:
    """Extract part number from filename (e.g., 'movie.part01.mkv' -> 1)."""
    match = re.search(r"part\s*0*(\d+)", filename, re.IGNORECASE)
    if match:
        return int(match.group(1))
    return 999999  # Fallback for non-matching files to go to end


@router.head("/playlist/{media_id}/{quality}.m3u8")
@router.get("/playlist/{media_id}/{quality}.m3u8")
async def get_playlist(media_id: str, quality: str):
    """Generate an M3U playlist for the multi-part files of a specific quality.

    media_id format (mirrors Stremio stream id):
        <imdb_id>[:<season>[:<episode>]]   e.g. tt1234567  or  tt1234567:1:2
    """
    try:
        parts = media_id.split(":")
        imdb_id = parts[0]
        season_num = int(parts[1]) if len(parts) > 1 else None
        episode_num = int(parts[2]) if len(parts) > 2 else None
    except (ValueError, IndexError):
        raise HTTPException(status_code=400, detail="Invalid ID format")

    media_details = await db.get_media_details(
        imdb_id=imdb_id,
        season_number=season_num,
        episode_number=episode_num,
    )

    if not media_details or "telegram" not in media_details:
        raise HTTPException(status_code=404, detail="No streams found")

    # Filter files by quality (exact match against the quality label).
    target_files = [
        f for f in media_details.get("telegram", [])
        if f.get("quality", "HD") == quality and f.get("id")
    ]

    if not target_files:
        raise HTTPException(status_code=404, detail="No files found for this quality")

    # Sort by part number so the player concatenates them in order.
    target_files.sort(key=lambda x: get_part_number(x.get("name", "")))

    base = _stream_base()
    m3u8_content = ["#EXTM3U"]
    for file_obj in target_files:
        name = file_obj.get("name", "Video")
        clean_name = re.sub(r"[^\w\s\-\.]", "", name)
        m3u8_content.append(f"#EXTINF:-1,{clean_name}")
        m3u8_content.append(f"{base}/dl/{PUBLIC_TOKEN}/{file_obj.get('id')}/video.mkv")

    return Response(content="\n".join(m3u8_content), media_type="audio/x-mpegurl")
