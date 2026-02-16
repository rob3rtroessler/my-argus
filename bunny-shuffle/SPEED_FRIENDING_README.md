# Speed-Friending Matcher System

An AI-powered student matching system that uses OpenAI's structured outputs to create meaningful connections based on interests, goals, and free-text responses.

## 📁 Project Structure

```
my-argus-app/
├── data/
│   ├── students_speed_friending.csv          # Sample student data (10 students)
│   ├── student_matches_example.json          # Example output for testing
│   └── student_matches.json                  # Generated matches (created by notebook)
├── notebooks/
│   └── student_matcher.ipynb                 # Main matching logic
└── webapp/
    └── student_matcher.html                  # Web interface to view matches
```

## 🚀 How It Works

### 1. **Student Data (CSV)**
Students submit a form with:
- `timestamp`: When they registered
- `name`: Their name
- `reason_to_participate`: Why they're attending
- `free_text`: Optional detailed information about interests, goals, projects

The system handles varying levels of engagement:
- Minimal responses: "Just curious", "Sounds fun"
- Detailed responses: Full descriptions of interests, projects, and goals

### 2. **AI Matching (Jupyter Notebook)**

The notebook (`notebooks/student_matcher.ipynb`) does the following:

1. **Loads student data** from the CSV
2. **Formats the data** into a readable prompt
3. **Calls OpenAI** with a structured output schema
4. **Receives structured JSON** with matches including:
   - Compatibility scores (0-100)
   - Specific reasons for the match
   - Conversation starters
5. **Saves results** to JSON file for the webapp

#### Key Features:
- Uses OpenAI's **Structured Outputs** for guaranteed JSON format
- Intelligent matching based on:
  - Shared interests and hobbies
  - Career and academic goals
  - Complementary skills
  - Motivation levels
  - Personality indicators

### 3. **Web Interface (HTML)**

A beautiful, modern web interface (`webapp/student_matcher.html`) that:
- Loads the generated JSON file
- Displays matches in an interactive card layout
- Shows compatibility scores, match reasons, and conversation starters
- Provides statistics (total matches, students matched, avg compatibility)
- Works completely client-side (no server required)

## 📝 Usage Instructions

### Step 1: Prepare Your Student Data

Create or update `data/students_speed_friending.csv` with your actual student data:

```csv
timestamp,name,reason_to_participate,free_text
2025-11-18 14:23:15,Emma Chen,Networking,I'm a CS major interested in AI/ML...
```

### Step 2: Run the Matching Algorithm

1. Open `notebooks/student_matcher.ipynb` in Jupyter
2. Run all cells sequentially
3. The notebook will:
   - Load your student data
   - Call OpenAI API
   - Generate matches
   - Save results to `data/student_matches.json`

### Step 3: View Results in the Webapp

**Option A: Test with example data**
```bash
cd webapp
open student_matcher.html
# Load data/student_matches_example.json in the interface
```

**Option B: Use your generated matches**
```bash
cd webapp
open student_matcher.html
# Load data/student_matches.json in the interface
```

## 🔑 API Configuration

The notebook includes your OpenAI API key. For production use, consider:

```python
import os
from dotenv import load_dotenv

load_dotenv()
os.environ["OPENAI_API_KEY"] = os.getenv("OPENAI_API_KEY")
```

## 📊 Sample Output Structure

```json
{
  "matches": [
    {
      "student_1": "Emma Chen",
      "student_2": "Sofia Rodriguez",
      "compatibility_score": 85,
      "match_reasons": [
        "Both interested in AI/ML and data science",
        "Shared passion for social impact"
      ],
      "conversation_starters": [
        "What brought you to study data science?",
        "What's your favorite AI/ML project?"
      ]
    }
  ]
}
```

## 🎨 Customization

### Modify the Matching Criteria

Edit the `system_prompt` in the notebook to change how students are matched:

```python
system_prompt = """You are an intelligent matching system...
- Add your custom criteria here
- Adjust scoring priorities
- Change conversation starter style
"""
```

### Adjust Number of Matches

Change the `user_prompt` to request more or fewer matches:

```python
user_prompt = f"""...
Please suggest the top 10-15 potential matches...  # Change this number
"""
```

### Style the Webapp

Edit `webapp/student_matcher.html` CSS section to match your branding:
- Colors
- Layout
- Card styles
- Animations

## 💡 Tips for Better Matches

1. **Encourage detailed responses**: Students with more information get better matches
2. **Use consistent formatting**: Help students understand what to include
3. **Pre-event survey**: Send the form a few days before the event
4. **Privacy considerations**: Only collect information students are comfortable sharing
5. **Manual review**: Review AI matches before the event for quality assurance

## 🔄 Workflow for Events

1. **Before Event**: 
   - Send form to students
   - Collect responses in CSV
   - Run matching algorithm
   - Review results

2. **During Event**:
   - Share matches with participants
   - Use conversation starters
   - Allow organic networking too

3. **After Event**:
   - Collect feedback
   - Adjust matching criteria
   - Iterate for next event

## 📈 Scaling Up

For larger events (50+ students):

1. Consider batch processing
2. Add filters (year, major, interests)
3. Implement rounds (1-1 matches per round)
4. Add a database backend
5. Consider a proper web app with Flask/FastAPI

## 🐛 Troubleshooting

**Issue**: CSV not loading
- Check file path is correct: `../data/students_speed_friending.csv`
- Verify CSV format (no extra commas, proper headers)

**Issue**: OpenAI API error
- Verify API key is valid
- Check you have credits/billing enabled
- Ensure you're using a model that supports structured outputs (`gpt-4o-2024-08-06`)

**Issue**: Webapp not displaying matches
- Check browser console for errors
- Verify JSON file is valid (use JSONLint)
- Make sure file paths are correct

## 📚 Next Steps

1. ✅ Create sample CSV with student data
2. ✅ Set up structured OpenAI API call
3. ✅ Build webapp to display results
4. 🔄 Test with real data
5. 🔄 Deploy for your event
6. 🔄 Collect feedback and iterate

## 📞 Support

For questions or improvements, feel free to modify the code and experiment!

