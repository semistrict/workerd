// Rewrites all request URLs to example.com.
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    url.hostname = "example.com";
    url.protocol = "https:";
    url.pathname = "/";
    return env.BACKEND.fetch(new Request(url.toString(), request));
  }
};
