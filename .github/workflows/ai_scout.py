name: Weekly Autonomous Free AI Server Hunter (HUTAN v31)
on:
  schedule:
    # هر هفته دوشنبه ساعت ۰۳:۳۰ به وقت UTC (قابل تغییر به هر بازه دلخواه)
    - cron: '30 3 * * 1,4'
  workflow_dispatch:
    inputs:
      focus:
        description: 'تمرکز اختیاری جستجوی هوش مصنوعی (خالی = پیش‌فرض ایران/آمریکا/گیمینگ)'
        required: false
        default: ''

permissions:
  contents: write
  models: read

concurrency:
  group: ai-scout
  cancel-in-progress: false

jobs:
  ai-hunt:
    runs-on: ubuntu-latest
    timeout-minutes: 15
    steps:
      - uses: actions/checkout@v4
      - name: Run Free AI Web Hunter & Live TCP Verifier
        run: python3 ai_scout.py
        env:
          GITHUB_TOKEN: ${{ secrets.GITHUB_TOKEN }}
          GEMINI_API_KEY: ${{ secrets.GEMINI_API_KEY }}
          GROQ_API_KEY: ${{ secrets.GROQ_API_KEY }}
          WORKER_URL: ${{ secrets.WORKER_URL }}
          AI_FOCUS: ${{ github.event.inputs.focus }}
      - name: Auto-Commit AI-Approved Server Sources & Report
        run: |
          git config user.name "hutan-ai-scout[bot]"
          git config user.email "github-actions[bot]@users.noreply.github.com"
          touch discovered_sources.json ai_scout_report.json
          git add discovered_sources.json ai_scout_report.json
          if ! git diff --staged --quiet; then
            git commit -m "AI Scout (v31): weekly vetted free server sources added automatically"
            git pull --rebase --autostash -X theirs || true
            git push || (git pull --rebase --autostash -X theirs && git push)
          fi
