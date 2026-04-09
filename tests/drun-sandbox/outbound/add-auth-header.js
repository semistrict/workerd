// Injects an X-Auth header and marks the response so the test can verify.
export default {
  async fetch(request, env) {
    const modified = new Request(request.url, {
      method: request.method,
      headers: new Headers([...request.headers.entries(), ["X-Auth", "Bearer test-token"]]),
      body: request.body,
    });
    const response = await env.BACKEND.fetch(modified);
    // Echo back that we injected the header so the test can verify.
    return new Response(response.body, {
      status: response.status,
      headers: new Headers([...response.headers.entries(), ["X-Injected", "true"]]),
    });
  }
};
