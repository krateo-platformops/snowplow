## 2027-01-02: snowplow serves the OpenAPI document only, without the page

`GET /swagger/doc.json` answers as before: the same document, the same headers, and it still requires a sign-in. The page that showed the document is gone. Since `/swagger/` requires a token in the `Authorization` header, a browser could no longer open that page by its address. Every other path under `/swagger/` is now a `404` in snowplow's usual error form for somebody who is signed in, and the same `401` as before for everybody else.

To look at the document, download it with your token and open the file in any OpenAPI viewer: `curl -H "Authorization: Bearer $TOKEN" -o snowplow-openapi.json .../swagger/doc.json`. The same file is `go/snowplow/docs/swagger.json` in the repository.

The modules `github.com/swaggo/http-swagger` and `github.com/swaggo/files` are no longer used. `github.com/swaggo/swag`, which generates the document, is now used by the tests only. A test builds the program and checks that none of them, and no such page, is in it.

**Upgrade note.** Whoever opened `/swagger/index.html` through a client that adds the header uses a viewer of their own now.
