"""
מציאת ה-Chat ID שלך בטלגרם.
1. שלח לבוט שלך הודעה כלשהי בטלגרם (למשל /start).
2. הרץ:  python get_chat_id.py
3. הדבק את הטוקן שקיבלת מ-BotFather.
"""
import json
import urllib.request

token = input("הדבק את הטוקן של הבוט (מ-BotFather): ").strip()
with urllib.request.urlopen(f"https://api.telegram.org/bot{token}/getUpdates", timeout=20) as r:
    data = json.load(r)

chats = {}
for u in data.get("result", []):
    msg = u.get("message") or u.get("channel_post") or u.get("my_chat_member") or {}
    chat = msg.get("chat")
    if chat:
        chats[chat["id"]] = chat.get("title") or chat.get("first_name") or chat.get("username") or ""

if not chats:
    print("לא נמצאו הודעות. שלח לבוט הודעה בטלגרם ונסה שוב.")
for cid, name in chats.items():
    print(f"Chat ID: {cid}   ({name})")
