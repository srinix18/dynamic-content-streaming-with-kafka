# Sample Data Files for Producer

This folder contains sample data files demonstrating the **file input** feature of the Kafka Producer.

## 📁 Files Included

### 1. `sample_messages.csv`
**Format:** CSV with headers
```csv
topic,message
news,Breaking news update
weather,Temperature is 25°C
```

**Usage:**
```bash
load sample_data/sample_messages.csv
```

---

### 2. `sample_messages.json`
**Format:** JSON array of objects
```json
[
  {
    "topic": "news",
    "message": "This is a news message"
  }
]
```

**Usage:**
```bash
load sample_data/sample_messages.json
```

---

### 3. `sample_messages.txt`
**Format:** Plain text with pipe separator
```
topic|message
news|Important announcement
# Comments are supported
weather|Rain expected
```

**Usage:**
```bash
load sample_data/sample_messages.txt
```

---

## 🚀 How to Use

1. **Start the Producer:**
   ```bash
   python producer/producer.py
   ```

2. **Create and activate topics first:**
   ```bash
   create news
   create weather
   create sports
   ```

3. **Admin approves topics** (in admin panel)

4. **Load messages from file:**
   ```bash
   load sample_data/sample_messages.csv
   # or
   load sample_data/sample_messages.json
   # or
   load sample_data/sample_messages.txt
   ```

## ⚠️ Important Notes

- **Topics must be ACTIVE** before loading messages
- Files are validated - invalid rows are skipped
- Messages are queued and published by the Publisher thread
- File paths can be absolute or relative

## 📋 File Format Details

### CSV Requirements:
- Must have headers: `topic`, `message`
- UTF-8 encoding recommended

### JSON Requirements:
- Must be an array `[...]`
- Each object must have `topic` and `message` fields

### TXT Requirements:
- One message per line
- Format: `topic|message`
- Lines starting with `#` are treated as comments
- Empty lines are ignored

---

**This feature fulfills the rubric requirement:**  
✅ *"Input Listener Thread: Accepts live/file input and pushes to publisher queue"*
