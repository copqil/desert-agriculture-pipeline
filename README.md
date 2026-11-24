# CEN2901 · تشغيل مصادر البيانات | Source containers

Extract this ZIP, start a Docker-compatible Linux engine, then open PowerShell in the folder containing compose.yaml.

```powershell
docker version
docker compose up --build -d
docker compose logs weather
curl.exe -N http://127.0.0.1:8765/stream
docker compose down
```

خدمة weather تطلب أسبوع 1–7 نوفمبر 2026 لبريدة من NASA وOpen-Meteo مرة واحدة وتحفظ JSON وCSV في مجلد output. بعد نجاحها يمكن أن تظهر Exited (0). خدمة irrigation تبث 24 سجلًا من البيانات السعودية المرفقة حسب ترتيب المصدر، بفاصل ثانية بين السجلات. يبدأ كل اتصال من السجل الأول وينتهي بعد الأخير. المنفذ متاح على جهازك فقط. لمعرفة الحالة افتح http://127.0.0.1:8765/health.

If upstream weather is unavailable, replay the included real snapshot with `docker compose run --rm weather python collector.py --sample --out /data`. A live retry is `docker compose run --rm weather`. Use the per-run sources.json to distinguish replay from live capture.

The weather collector targets this fixed pilot week. The static irrigation stream emits the GASTAT Qassim 2017 Table 20 total first, followed by 23 SIO branch-year records (2020–2023). Source links and methods are in irrigation/sources.json and sample/source_requests.json. The one-second delay controls replay pacing and does not describe upstream update frequency.
