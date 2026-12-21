# استوديو خطوط بيانات ETL ببايثون | Python ETL Pipeline Studio

**المبرمج مرتضى / Programmer Mortada**

- ▶️ المعاينة / Preview: https://murtaza-omr.github.io/python-etl-pipeline-studio/
- 📦 المستودع / Repository: https://github.com/Murtaza-omr/python-etl-pipeline-studio

## العربية

استوديو ETL حقيقي يعمل بالكامل في المتصفح: حمّل بياناتك CSV أو JSON، ابنِ خط بيانات من خطوات حقيقية تُحسب فعلياً على بياناتك، راقب لوحة تحكم حية بـ8 مؤشرات محسوبة، ثم صدّر النتيجة أو ولّد كود بايثون حقيقياً ينفّذ نفس الخطوات. بياناتك لا تغادر جهازك، والبيانات التجريبية موسومة بوضوح كعيّنات.

### الميزات
- مصدر رئيسي + مصدر ثانٍ للربط: لصق أو رفع CSV (محلّل قوي: اقتباسات، فواصل، CRLF، BOM) أو JSON (مصفوفة كائنات)، مع استنتاج نوع كل عمود (رقم/تاريخ/منطقي/نص) ومعالجة القيم الفارغة.
- 10 أنواع خطوات تُضاف وتُرتّب وتُفعّل/تُعطّل وتُحسب فوراً: تصفية، اشتقاق عمود بتعبير آمن (+ − × ÷ % أو دمج نصي؛ القسمة على صفر = فارغ + تحذير)، تحويل نوع مع عدّ الإخفاقات، تعبئة مفقود (ثابت/متوسط/وسيط)، إزالة تكرار، فرز رقمي واعٍ (الفارغ أخيراً)، تحديد N، تجميع Group-By (مجموع/متوسط/عدد/أدنى/أعلى، مع عمود `row_count` لعدد صفوف كل مجموعة)، ربط Join داخلي/أيسر (مفاتيح يمين مكررة: أول تطابق + تحذيرات، والأعمدة المتعارضة تُسبق بـ `r_`)، واختيار أعمدة.
- إحصائيات لكل خطوة: صفوف داخلة ← خارجة، زمن، تحذيرات. خطوة تشير لعمود مفقود تُظهر خطأ حقيقياً ويتوقف الخط عندها — المخرجات تبقى آخر نتيجة سليمة.
- لوحة تحكم بارزة: 8 مؤشرات محسوبة (صفوف إدخال/مخرجات، أعمدة، خطوات مفعّلة، اكتمال %، تكرارات أزيلت، زمن تنفيذ، والمؤشر الثامن: نسبة تطابق الربط، أو عدد المجموعات، أو اكتمال المصدر الثاني %، أو عدد الخطوات ذات التحذيرات) مع عدّادات ورسوم متحركة.
- مخطط مخرجات (نوع، فارغ، فريد، أدنى/أعلى/متوسط)، لوحة جودة بيانات (اكتمال، صفوف مكررة، أعمدة ثابتة، أعمدة مختلطة الأنواع)، معاينة أول 50 صفاً.
- تصدير CSV (مع تحييد حقن الصيغ) /JSON، تصدير/استيراد إعداد الخط JSON مع تحقق صارم (الاستيراد غير الصالح يُرفض وتُحفظ خطواتك الحالية)، وتوليد سكربت بايثون حقيقي (مكتبة قياسية فقط) بنفس دلالات الخطوات مع نسخ وتنزيل.
- مساعد صابونة AI داخل المشروع يجيب عن أسئلة المشروع وبياناتك الحالية محلياً، والأسئلة العامة عبر خدمة صابونة.
- ثنائي اللغة بالكامل عربي RTL / إنجليزي LTR، تصميم زجاجي حديث متجاوب مع الهاتف.

### طريقة الاستخدام
1. افتح رابط المعاينة — ستجد عيّنة طلبات وعيّنة عملاء (بيانات تجريبية موسومة) ومثالاً جاهزاً: اشتقاق `total = qty × price` ثم تصفية الملغاة ثم ربط العملاء ثم تجميع حسب المنطقة.
2. أو الصق/ارفع بياناتك CSV/JSON في المصدر الرئيسي واضغط «تحميل البيانات»، والمصدر الثاني إذا أردت ربطاً.
3. أضف خطوات من أزرار الإضافة، عدّل عناصرها، رتّبها بالأسهم، فعّلها/عطّلها بالمفتاح — كل شيء يُعاد حسابه فوراً.
4. راقب لوحة التحكم ورسومها وإحصائيات كل خطوة، وافحص المخطط وجودة البيانات.
5. صدّر المخرجات CSV/JSON، أو إعداد الخط JSON لاستيراده لاحقاً، أو ولّد كود بايثون وانسخه/نزّله.

### واجهة سطر الأوامر (etl_studio.py — مكتبة قياسية فقط)
```bash
python3 etl_studio.py --help
python3 etl_studio.py demo etl_demo            # يكتب عيّنات + خطاً ويشغّله
python3 etl_studio.py validate pipeline.json  # التحقق من إعداد خط
python3 etl_studio.py run pipeline.json input.csv output.csv --join customers.csv
```
نفس دلالات خطوات الواجهة، مع طباعة صفوف كل خطوة ورموز خروج واضحة (0 نجاح، 1 خطأ خطوة، 2 إعداد/ملف/بيانات غير صالحة) ورسائل خطأ نظيفة دون تتبّعات.

---

## English

A real ETL studio that runs entirely in your browser: load CSV or JSON, build a pipeline of real steps that actually compute on your data, watch a live dashboard with 8 computed metrics, then export the result or generate real Python code implementing the same steps. Your data never leaves your device, and sample data is clearly labelled as sample.

### Features
- Main source + second join source: paste or upload CSV (robust parser: quotes, commas, CRLF, BOM) or JSON (array of objects), per-column type inference (number/date/bool/text) and null handling.
- 10 step types you can add, reorder, enable/disable, recomputed live: filter, derive with a safe expression (+ − × ÷ % or text concat; division by zero = null + warning), cast with failure count, fill missing (constant/mean/median), dedupe, numeric-aware sort (nulls last), limit N, group-by aggregate (sum/avg/count/min/max, with a `row_count` column for rows per group), inner/left join (duplicate right keys: first match + warnings, colliding columns prefixed `r_`), and select columns.
- Per-step stats: rows in → out, ms, warnings. A step referencing a missing column shows a real error and the pipeline stops there — output stays the last good result.
- Prominent dashboard: 8 computed metrics (input/output rows, columns, active steps, completeness %, duplicates removed, execution ms, and an eighth metric: join match %, or group count, or second-source completeness %, or steps with warnings) with animated counters and charts.
- Output schema (type, nulls, unique, min/max/mean), data-quality panel (completeness, duplicate rows, constant columns, type-mixed columns), first-50-rows preview.
- Export CSV (formula-injection neutralized) /JSON, export/import pipeline JSON config with strict validation (an invalid import is rejected and your current steps are kept), and generate a real stdlib-only Python script with the same step semantics, with copy + download.
- Sabouna AI assistant inside the project answers project/data questions locally from your live numbers, general questions via the Sabouna service.
- Fully bilingual Arabic RTL / English LTR, modern glass design, mobile responsive.

### How to use
1. Open the preview link — sample orders and sample customers (labelled sample data) load with a preset example: derive `total = qty × price`, filter out cancelled, join customers, group by region.
2. Or paste/upload your own CSV/JSON in the main source and press "Load data"; add a second source if you want a join.
3. Add steps with the add buttons, edit their controls, reorder with arrows, toggle them on/off — everything recomputes live.
4. Watch the dashboard, charts and per-step stats; check the schema and data-quality panels.
5. Export output CSV/JSON, the pipeline JSON config for later import, or generate Python code to copy/download.

### CLI (etl_studio.py — stdlib only)
```bash
python3 etl_studio.py --help
python3 etl_studio.py demo etl_demo            # writes samples + pipeline and runs them
python3 etl_studio.py validate pipeline.json  # validate a pipeline config
python3 etl_studio.py run pipeline.json input.csv output.csv --join customers.csv
```
Same step semantics as the web UI, prints per-step rows, clear exit codes (0 ok, 1 step error, 2 invalid config/file/data) and clean error messages without tracebacks.

---

## التواصل / Contact
- Instagram: [@hd34](https://instagram.com/hd34)
- Phone: [+17633422732](tel:+17633422732)
- Phone: [+447576061496](tel:+447576061496)

**المبرمج مرتضى / Programmer Mortada**
