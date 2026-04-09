// Only allows GET, HEAD, OPTIONS. Blocks all other methods.
export default {
  async fetch(request, env) {
    const safe = ["GET", "HEAD", "OPTIONS"];
    if (!safe.includes(request.method)) {
      return new Response("Method not allowed: " + request.method + "\n", { status: 405 });
    }
    return env.BACKEND.fetch(request);
  }
};
