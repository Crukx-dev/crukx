import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { postgresStore } from "../src/index.js";

// pg is loaded lazily inside postgresStore, so we can mock it here.
const mockEnd = vi.fn();
const mockQuery = vi.fn();
const MockPool = vi.fn().mockImplementation(() => ({
  query: mockQuery,
  end: mockEnd,
}));

vi.mock("pg", () => ({
  Pool: MockPool,
}));

describe("postgresStore (connection string + pooling)", () => {
  beforeEach(() => {
    MockPool.mockClear();
    mockEnd.mockClear();
    mockQuery.mockClear();
  });

  it("creates a pg Pool from the connection string and max connections", async () => {
    const store = await postgresStore(
      "postgres://postgres:test@localhost:5432/crukx",
      { max: 7 },
    );
    expect(MockPool).toHaveBeenCalledTimes(1);
    expect(MockPool).toHaveBeenCalledWith({
      connectionString: "postgres://postgres:test@localhost:5432/crukx",
      max: 7,
    });
    expect(store).toBeDefined();
    store.close();
    expect(mockEnd).toHaveBeenCalledTimes(1);
  });

  it("defaults max to 10", async () => {
    await postgresStore("postgres://localhost:5432/crukx");
    expect(MockPool).toHaveBeenLastCalledWith({
      connectionString: "postgres://localhost:5432/crukx",
      max: 10,
    });
  });

  it("close() on a store wrapping a client you created is a no-op", async () => {
    const { PostgresStore } = await import("../src/postgres.js");
    const store = new PostgresStore({ query: mockQuery });
    expect(() => store.close()).not.toThrow();
    expect(mockEnd).not.toHaveBeenCalled();
  });
});
