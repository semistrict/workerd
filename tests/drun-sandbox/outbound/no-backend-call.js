// Intentionally does NOT call env.BACKEND.fetch().
// Returns a canned response to prove the outbound worker controls all network access.
export default {
  async fetch(request, env) {
    return new Response("intercepted: request to " + request.url + " was caught\n", {
      status: 200,
    });
  }
};
