import { migrate } from "@tenaz/migrations";
import pg from "pg";
import type { TestProject } from "vitest/node";
import { createDatabase, databaseUrl, dropDatabase, repoMigrationsDir, uniqueDatabaseName } from "./databases.ts";
import { startTestServer } from "./server.ts";
import "./provided.ts";

/**
 * Starts PostgreSQL once for the integration project and builds a template database with the
 * tenaz schema. Each test file then gets its own copy of the template, so files run in parallel.
 */
export default async function setup(project: TestProject): Promise<() => Promise<void>> {
  const server = await startTestServer();
  const template = uniqueDatabaseName("tenaz_template");

  try {
    await createDatabase(server.adminUrl, { name: template });
    const client = new pg.Client({ connectionString: databaseUrl(server.adminUrl, template) });
    await client.connect();
    try {
      await migrate(client, { dir: repoMigrationsDir });
    } finally {
      await client.end();
    }
  } catch (error) {
    await server.stop();
    throw error;
  }

  project.provide("tenazAdminUrl", server.adminUrl);
  project.provide("tenazTemplateDatabase", template);

  return async () => {
    await dropDatabase(server.adminUrl, template);
    await server.stop();
  };
}
