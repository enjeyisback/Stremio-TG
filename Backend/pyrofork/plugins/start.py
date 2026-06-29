from pyrogram import filters, Client, enums
from pyrogram.types import Message
from Backend.helper.settings_manager import SettingsManager
from Backend.config import Telegram
from Backend.fastapi.security.tokens import PUBLIC_TOKEN


@Client.on_message(filters.command('start') & filters.private, group=10)
async def send_start_message(client: Client, message: Message):
    """This fork has no token/subscription gating — every install uses a single
    public addon link. Only the owner gets the link via /start."""
    try:
        user_id = (
            (message.from_user.id if message.from_user else None)
            or (message.sender_chat.id if message.sender_chat else None)
            or message.chat.id
        )

        if user_id != Telegram.OWNER_ID:
            return

        base_url = SettingsManager.current().base_url
        addon_url = f"{base_url}/stremio/{PUBLIC_TOKEN}/manifest.json"

        await message.reply_text(
            '🎉 <b>Welcome to the Telegram Stremio Media Server!</b>\n\n'
            'Here is your Stremio Addon link:\n\n'
            '🎬 <b>Stremio Addon — Install Link:</b>\n'
            f'<code>{addon_url}</code>\n\n'
            'Tap the link above → <b>Install</b> in Stremio to start watching!',
            quote=True,
            parse_mode=enums.ParseMode.HTML
        )
    except Exception as e:
        await message.reply_text(f"⚠️ Error: {e}")
        print(f"Error in /start handler: {e}")
