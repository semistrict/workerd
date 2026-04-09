// Only allows requests to example.com, blocks everything else.
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.hostname !== "example.com") {
      return new Response("blocked: " + url.hostname + " not allowed\n", { status: 403 });
    }
    return env.BACKEND.fetch(request);
  }
};
