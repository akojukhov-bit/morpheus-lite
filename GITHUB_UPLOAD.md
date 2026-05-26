# How to upload Morpheus Lite to GitHub

## Option A: GitHub web upload

1. Create a new GitHub repository, for example `morpheus-lite`.
2. Do not initialize it with a README if you plan to upload this folder as-is.
3. Upload all files from this folder.
4. Commit with a message such as:

```text
Initial Morpheus Lite prototype
```

## Option B: Git command line

From inside this project folder:

```bash
git init
git add .
git commit -m "Initial Morpheus Lite prototype"
git branch -M main
git remote add origin https://github.com/<YOUR-USERNAME>/morpheus-lite.git
git push -u origin main
```

Replace `<YOUR-USERNAME>` with your GitHub username or organization.
