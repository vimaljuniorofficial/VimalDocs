# Vimal Docs — Personal Document Locker

Vimal Docs is a privacy-first personal document vault delivered as a self-contained single-file web application (`index.html`). All documents, folders, metadata, share links, and security settings are stored locally in your browser using IndexedDB—no external database or cloud upload is required.

## Features

- **Passcode Vault Lock**: Optional local lock screen protected with `PBKDF2-SHA256` (150,000 iterations) and configurable auto-lock timeout, or skip lock setup for instant access.
- **Offline IndexedDB Storage**: Stores binary file blobs and metadata locally on-device with live storage quota tracking and a custom storage cap option.
- **Drag-and-Drop & Multi-File Upload**: Supports PDF, Word (`doc`, `docx`), Excel (`xls`, `xlsx`), PowerPoint (`ppt`, `pptx`), images (`jpg`, `jpeg`, `png`, `webp`), plain text (`txt`), and archives (`zip`, `rar`) up to 200 MB per file.
- **Grid & Table Views**: Switch between folded-corner paper thumbnail cards and a sortable, filterable list view with instant search across file names, tags, and notes.
- **Built-In Document Previewer**: Preview images, PDFs, and text files directly in a full-screen viewer with file inspection, tagging, renaming, and inline navigation.
- **Folders, Categories & Favorites**: Organize documents into custom folders, 10 built-in or custom categories, starred favorites, and recent files.
- **Bulk Operations & ZIP Packaging**: Select multiple files to download as a single `.zip` archive, move between folders, favorite, or send to Trash.
- **Protected Share Links**: Generate local `#share=` viewer links with optional password protection, expiration times, view-only or download permissions, and instant revocation.
- **Backups, Exports & Maintenance**: Create full `.zip` vault backups, restore from backup archives, export document indexes as CSV or JSON, scan for duplicates, and inspect the activity ledger.
- **Light & Dark Themes**: Precision Swiss archival interface with system-aware light and dark mode support and responsive mobile navigation.

## Getting Started

### Option 1: Open Directly
Because the entire application lives inside `index.html`, you can open it directly in any modern browser or host `index.html` on any static web server.

> **Note:** Web Crypto `PBKDF2` hashing requires a secure context (`https://` or `http://localhost`). A fallback hash is automatically used on non-secure origins, though serving over `localhost` or HTTPS is recommended.

### Option 2: Run Locally with Vite

```bash
npm install
npm run dev
```

The development server runs at `http://localhost:3000`.

### Build for Production

```bash
npm run build
npm run preview
```

## Deploying to Vercel

This repository includes a preconfigured `vercel.json` for zero-config static deployment on Vercel:

1. Push the repository to GitHub, GitLab, or Bitbucket (or use the Vercel CLI).
2. Import the project into [Vercel](https://vercel.com/).
3. Vercel automatically detects the Vite configuration (`npm run build` outputting to `dist`).
4. Click **Deploy**.

Or deploy via the Vercel CLI:

```bash
npm i -g vercel
vercel --prod
```

## Project Structure

```text
├── index.html      # Complete self-contained Vimal Docs app (HTML, CSS, JS)
├── vercel.json     # Vercel static Vite deployment & SPA rewrite config
├── package.json    # Vite scripts and tooling
└── vite.config.ts  # Vite build configuration
```

## Privacy Notice

All uploaded documents remain strictly inside your browser's local IndexedDB (`mydocs` store) on your device. Clearing site data or browser storage for the domain permanently removes stored files unless you export a ZIP backup first.
