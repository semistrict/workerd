// Logs all outbound requests via console.log, then forwards them.
export default {
  async fetch(request, env) {
    console.log("OUTBOUND:", request.method, request.url);
    return env.BACKEND.fetch(request);
  }
};
