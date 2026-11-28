/**
 * symbols.js
 *
 * The client for GET /symbols (backend/routers/symbols.py, Phase 5a): the
 * symbols DSView ingests, each with its catalogue entry, parsed by
 * lib/symbols.js.
 *
 * Author: @DS
 */

import { BACKEND_HTTP_URL } from "../config.js";
import { parseSymbols } from "../lib/symbols.js";

export async function fetchSymbols() {
  const response = await fetch(`${BACKEND_HTTP_URL}/symbols`);
  if (!response.ok) throw new Error(`GET /symbols failed: ${response.status} ${response.statusText}`);
  return parseSymbols(await response.json());
}
