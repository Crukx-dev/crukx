import { describe, expect, it } from "vitest";
import { anonymous, network } from "../lib/limits";

const from = (ip?: string) =>
  network(new Headers(ip ? { "x-real-ip": ip } : {}));

describe("visitor address", () => {
  it("treats one IPv6 /64 as one visitor", () => {
    expect(from("2001:db8:1:2::1")).toBe("2001:db8:1:2");
    expect(from("2001:0db8:0001:0002:ffff:1:2:3")).toBe("2001:db8:1:2");
    expect(from("2001:db8:1:3::1")).not.toBe(from("2001:db8:1:2::1"));
    expect(from("2001:db8::1")).toBe("2001:db8:0:0");
    expect(from("::1")).toBe("0:0:0:0");
  });
  it("keeps IPv4 addresses separate, also when written as IPv6", () => {
    expect(from("203.0.113.7")).toBe("203.0.113.7");
    expect(from("::ffff:203.0.113.7")).toBe("203.0.113.7");
  });
  it("gives requests without an address one shared limit", () => {
    expect(from()).toBe("unknown");
  });
  it("ignores x-forwarded-for, which a visitor can send", () => {
    expect(network(new Headers({ "x-forwarded-for": "1.2.3.4" }))).toBe(
      "unknown",
    );
  });
  it("hashes addresses with a key", () => {
    expect(anonymous("203.0.113.7", "a")).not.toBe(
      anonymous("203.0.113.7", "b"),
    );
    expect(anonymous("203.0.113.7", "a")).not.toContain("203");
  });
});
