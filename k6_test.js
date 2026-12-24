import http from "k6/http";
import { check } from "k6";

const BASE_URL = __ENV.BASE_URL || "http://127.0.0.1";
const MODE = __ENV.MODE || "get"; // "get", "post", or "bulk"
const BATCH_SIZE = Number(__ENV.BATCH_SIZE || 1000);

export const options = {
  scenarios: {
    burst_10k: {
      executor: "shared-iterations",
      vus: Number(__ENV.VUS || 500),
      iterations: Number(__ENV.ITERATIONS || 10000),
      maxDuration: "60s",
    },
  },
};

export default function () {
  if (MODE === "bulk") {
    const users = [];
    for (let i = 0; i < BATCH_SIZE; i++) {
      const id = `${__VU}_${__ITER}_${i}_${Date.now()}`;
      users.push({
        name: `K6 Bulk ${id}`,
        email: `k6_bulk_${id}@example.com`,
      });
    }
    const res = http.post(`${BASE_URL}/users/bulk`, JSON.stringify({ users }), {
      headers: { "Content-Type": "application/json" },
    });
    check(res, { "status is 202": (r) => r.status === 202 });
  } else if (MODE === "post") {
    const id = `${__VU}_${__ITER}_${Date.now()}`;
    const payload = JSON.stringify({
      name: `K6 User ${id}`,
      email: `k6_${id}@example.com`,
    });
    const res = http.post(`${BASE_URL}/users`, payload, {
      headers: { "Content-Type": "application/json" },
    });
    check(res, { "status is 202": (r) => r.status === 202 });
  } else {
    const res = http.get(`${BASE_URL}/users`);
    check(res, { "status is 200": (r) => r.status === 200 });
  }
}
