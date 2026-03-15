import express from "express";
import { createServer } from "http";
import { Server } from "socket.io";
import path from "path";
import fs from "fs";
import { fileURLToPath } from "url";
import Database from "better-sqlite3";
import pkg from "pg";
const { Pool } = pkg;
import { createServer as createViteServer } from "vite";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const rawDatabaseUrl = process.env.DATABASE_URL?.trim();

// Database Abstraction
interface DB {
  exec: (sql: string) => void;
  prepare: (sql: string) => {
    run: (...args: any[]) => { lastInsertRowid?: number | bigint };
    all: (...args: any[]) => any[];
    get: (...args: any[]) => any;
  };
}

let db: DB;

if (rawDatabaseUrl) {
  console.log("Using PostgreSQL for persistence...");
  const pool = new Pool({
    connectionString: rawDatabaseUrl,
    ssl: { rejectUnauthorized: false }
  });

  db = {
    exec: async (sql: string) => { await pool.query(sql); },
    prepare: (sql: string) => {
      // Convert SQLite style ? to PG style $1, $2...
      let pgSql = sql;
      let count = 1;
      while (pgSql.includes('?')) {
        pgSql = pgSql.replace('?', `$${count++}`);
      }
      
      return {
        run: async (...args: any[]) => {
          const res = await pool.query(pgSql, args);
          return { lastInsertRowid: res.rows[0]?.id };
        },
        all: async (...args: any[]) => {
          const res = await pool.query(pgSql, args);
          return res.rows;
        },
        get: async (...args: any[]) => {
          const res = await pool.query(pgSql, args);
          return res.rows[0];
        }
      };
    }
  } as any;
} else {
  console.log("Using local SQLite...");
  const sqlite = new Database("issues.db");
  db = sqlite as any;
}

// Initialize database
const initDb = async () => {
  const schema = `
    CREATE TABLE IF NOT EXISTS issues (
      id SERIAL PRIMARY KEY,
      maddeNo INTEGER,
      jobId TEXT,
      title TEXT,
      env TEXT,
      "desc" TEXT,
      priority TEXT,
      status TEXT,
      type TEXT,
      imageUrls TEXT,
      createdAt TEXT
    )
  `;
  
  if (rawDatabaseUrl) {
    // PG specific init
    const pool = new Pool({ connectionString: rawDatabaseUrl, ssl: { rejectUnauthorized: false } });
    await pool.query(schema.replace('id SERIAL PRIMARY KEY', 'id SERIAL PRIMARY KEY').replace('maddeNo INTEGER', 'maddeNo INTEGER'));
    try { await pool.query("ALTER TABLE issues ADD COLUMN type TEXT DEFAULT 'INC'"); } catch (e) {}
    await pool.end();
  } else {
    // SQLite specific init
    (db as any).exec(schema.replace('SERIAL PRIMARY KEY', 'INTEGER PRIMARY KEY AUTOINCREMENT').replace('"desc"', 'desc'));
    try { (db as any).prepare("ALTER TABLE issues ADD COLUMN type TEXT DEFAULT 'INC'").run(); } catch (e) {}
  }
};

process.on('uncaughtException', (err) => {
  console.error('Uncaught Exception:', err);
});

process.on('unhandledRejection', (reason, promise) => {
  console.error('Unhandled Rejection at:', promise, 'reason:', reason);
});

async function startServer() {
  console.log("Starting server...");
  try {
    await initDb();
    console.log("Database initialized successfully.");
  } catch (error) {
    console.error("Failed to initialize database:", error);
    // Don't exit, maybe it can start without DB for health checks
  }

  const app = express();
  const httpServer = createServer(app);
  const io = new Server(httpServer);
  const PORT = 3000;

  app.use(express.json({ limit: '100mb' }));
  app.use(express.urlencoded({ limit: '100mb', extended: true }));

  // Request logging
  app.use((req, res, next) => {
    console.log(`${new Date().toISOString()} - ${req.method} ${req.url} - Host: ${req.headers.host}`);
    next();
  });

  // Basic health check at the very top
  app.get("/ping", (req, res) => {
    console.log("Ping received");
    res.send("pong");
  });

  app.get("/api/health", async (req, res) => {
    res.json({ 
      status: "ok", 
      database: rawDatabaseUrl ? "PostgreSQL" : "SQLite",
      env: process.env.NODE_ENV,
      time: new Date().toISOString()
    });
  });

  app.get("/api/issues", async (req, res) => {
    try {
      const issues = await db.prepare("SELECT * FROM issues ORDER BY id DESC").all();
      res.json(issues.map((i: any) => ({
        ...i,
        imageUrls: JSON.parse(i.imageUrls || '[]')
      })));
    } catch (error: any) {
      console.error("GET /api/issues error:", error);
      res.status(500).json({ error: error.message });
    }
  });

  app.post("/api/issues", async (req, res) => {
    try {
      const { jobId, title, env, desc, priority, status, type, imageUrls } = req.body;
      
      const maxMadde = await db.prepare("SELECT MAX(maddeNo) as max FROM issues").get() as any;
      const nextMaddeNo = (maxMadde?.max || 0) + 1;
      
      const createdAt = new Date().toLocaleString('tr-TR');
      
      const insertSql = `
        INSERT INTO issues (maddeNo, jobId, title, env, ${rawDatabaseUrl ? '"desc"' : 'desc'}, priority, status, type, imageUrls, createdAt)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ${rawDatabaseUrl ? 'RETURNING id' : ''}
      `;
      
      const info = await db.prepare(insertSql).run(nextMaddeNo, jobId, title, env, desc, priority, status, type || 'INC', JSON.stringify(imageUrls), createdAt);
      
      const newIssue = {
        id: rawDatabaseUrl ? (info as any).lastInsertRowid : info.lastInsertRowid,
        maddeNo: nextMaddeNo,
        jobId,
        title,
        env,
        desc,
        priority,
        status,
        type: type || 'INC',
        imageUrls,
        createdAt
      };
      
      io.emit("issue:created", newIssue);
      res.json(newIssue);
    } catch (error: any) {
      console.error(error);
      res.status(500).json({ error: error.message });
    }
  });

  app.put("/api/issues/:id", async (req, res) => {
    try {
      const { id } = req.params;
      const { jobId, title, env, desc, priority, status, type, imageUrls } = req.body;
      
      const updateSql = `
        UPDATE issues 
        SET jobId = ?, title = ?, env = ?, ${rawDatabaseUrl ? '"desc"' : 'desc'} = ?, priority = ?, status = ?, type = ?, imageUrls = ?
        WHERE id = ?
      `;
      
      await db.prepare(updateSql).run(jobId, title, env, desc, priority, status, type || 'INC', JSON.stringify(imageUrls), id);
      
      const updatedIssue = await db.prepare("SELECT * FROM issues WHERE id = ?").get(id) as any;
      const issue = {
        ...updatedIssue,
        imageUrls: JSON.parse(updatedIssue.imageUrls || '[]')
      };
      
      io.emit("issue:updated", issue);
      res.json(issue);
    } catch (error: any) {
      console.error(error);
      res.status(500).json({ error: error.message });
    }
  });

  app.delete("/api/issues/:id", async (req, res) => {
    const { id } = req.params;
    await db.prepare("DELETE FROM issues WHERE id = ?").run(id);
    io.emit("issue:deleted", id);
    res.json({ success: true });
  });

  // Test route to verify server is reachable in production
  app.get("/api/test", (req, res) => {
    res.json({ message: "Server is reachable", env: process.env.NODE_ENV });
  });

  // SPA Fallback and Static Files
  const distPath = path.join(process.cwd(), "dist");
  const hasDist = fs.existsSync(distPath);
  
  console.log(`Checking for dist folder at: ${distPath} - Found: ${hasDist}`);

  if (hasDist) {
    console.log("Serving static files from dist...");
    app.use(express.static(distPath));
    
    // API routes are already defined above, so this catch-all is for SPA routing
    app.get("*", (req, res) => {
      // Don't fallback for API routes
      if (req.url.startsWith("/api")) {
        return res.status(404).json({ error: "API route not found" });
      }
      res.sendFile(path.join(distPath, "index.html"));
    });
  } else {
    console.log("Dist folder not found. Falling back to Vite dev middleware...");
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: "spa",
    });
    app.use(vite.middlewares);
  }

  httpServer.listen(PORT, "0.0.0.0", () => {
    console.log(`Server running on http://localhost:${PORT} in ${process.env.NODE_ENV || 'development'} mode`);
    if (rawDatabaseUrl) {
      console.log("Connected to PostgreSQL");
    } else {
      console.log("Connected to SQLite");
    }
  });
}

startServer();
