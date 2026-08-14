
test_that("cache_layered: basic operations", {
  m1 <- cache_mem()
  m2 <- cache_mem()
  cl <- cache_layered(m1, m2)

  expect_true(is.key_missing(cl$get("a")))
  expect_false(cl$exists("a"))

  cl$set("a", 100)
  # set() writes through to every layer
  expect_identical(m1$get("a"), 100)
  expect_identical(m2$get("a"), 100)
  expect_identical(cl$get("a"), 100)
  expect_true(cl$exists("a"))
  expect_identical(cl$keys(), "a")

  cl$remove("a")
  expect_false(m1$exists("a"))
  expect_false(m2$exists("a"))
  expect_true(is.key_missing(cl$get("a")))

  m1$set("b", 1)
  m2$set("c", 2)
  expect_setequal(cl$keys(), c("b", "c"))
  cl$reset()
  expect_identical(cl$keys(), character(0))
})


test_that("cache_layered: a hit in a lower layer is promoted upward", {
  m1 <- cache_mem()
  m2 <- cache_mem()
  m3 <- cache_mem()
  cl <- cache_layered(m1, m2, m3)

  m3$set("a", 100)
  expect_false(m1$exists("a"))
  expect_false(m2$exists("a"))

  expect_identical(cl$get("a"), 100)

  # The value is now present in the layers that were searched and missed.
  expect_identical(m1$get("a"), 100)
  expect_identical(m2$get("a"), 100)
})


test_that("cache_layered: handling missing values", {
  cl <- cache_layered(cache_mem(), cache_mem())
  expect_true(is.key_missing(cl$get("abcd")))
  expect_identical(cl$get("abcd", missing = NULL), NULL)
  expect_identical(cl$get("abcd", missing = -1), -1)
  expect_error(cl$get("abcd", missing = stop("Missing key")), "^Missing key$")

  cl <- cache_layered(cache_mem(), cache_mem(), missing = NULL)
  expect_null(cl$get("abcd"))
  cl$set("a", 100)
  expect_identical(cl$get("a"), 100)
  expect_true(is.key_missing(cl$get("abcd", missing = key_missing())))

  cl <- cache_layered(cache_mem(), cache_mem(), missing = stop("Missing key"))
  expect_error(cl$get("abcd"), "^Missing key$")
  cl$set("a", 100)
  expect_identical(cl$get("a"), 100)
  expect_null(cl$get("abcd", missing = NULL))

  # The `missing` expression must not be evaluated when the key is found.
  cl <- cache_layered(cache_mem(), missing = stop("Should not be evaluated"))
  cl$set("a", 100)
  expect_identical(cl$get("a"), 100)
})


test_that("cache_layered: layers with a custom `missing` are still searched", {
  # Regression test for r-lib/cachem#26. A layer whose own `missing` value is
  # not key_missing() must not make the layered cache report a miss as a hit,
  # or stop the search before reaching the layers below it.

  # Layer 1 returns NULL on a miss.
  m1 <- cache_mem(missing = NULL)
  m2 <- cache_mem()
  cl <- cache_layered(m1, m2)
  m2$set("a", 100)
  expect_identical(cl$get("a"), 100)
  expect_identical(m1$get("a"), 100)   # promoted, not poisoned with NULL

  # Layer 1 throws on a miss.
  m1 <- cache_mem(missing = stop("Missing key"))
  m2 <- cache_mem()
  cl <- cache_layered(m1, m2)
  m2$set("a", 100)
  expect_identical(cl$get("a"), 100)
  # A key that is in no layer still reports a miss the layered cache's way.
  expect_true(is.key_missing(cl$get("b")))

  # A middle layer with a custom `missing` must not shadow the layers below it.
  m1 <- cache_mem()
  m2 <- cache_mem(missing = NULL)
  m3 <- cache_mem()
  cl <- cache_layered(m1, m2, m3)
  m3$set("a", 100)
  expect_identical(cl$get("a"), 100)
  expect_identical(m1$get("a"), 100)
  expect_identical(m2$get("a"), 100)

  # The last layer's `missing` value must not leak out of the layered cache.
  cl <- cache_layered(cache_mem(), cache_mem(missing = NULL))
  expect_true(is.key_missing(cl$get("nope")))

  cl <- cache_layered(cache_mem(), cache_mem(missing = stop("Missing key")))
  expect_true(is.key_missing(cl$get("nope")))
})


test_that("cache_layered: its own `missing` is not used to detect layer misses", {
  # Two different things share the name `missing`: what the caller gets back
  # when no layer has the key, and the signal a layer uses to say "I don't have
  # it". Only the first is configurable. If the layered cache forwarded its own
  # `missing` down to the layers, then setting it to NULL would make every
  # layer miss look like a hit on NULL, and the search would stop at layer 1.
  m1 <- cache_mem()
  m2 <- cache_mem()
  cl <- cache_layered(m1, m2, missing = NULL)
  m2$set("a", 100)
  expect_identical(cl$get("a"), 100)
  expect_identical(m1$get("a"), 100)   # promoted, not poisoned with NULL
  expect_null(cl$get("nope"))

  # Likewise, a `missing` that throws must not throw on the way through a
  # layer that simply doesn't hold the key.
  m3 <- cache_mem()
  m4 <- cache_mem()
  cl <- cache_layered(m3, m4, missing = stop("Missing key"))
  m4$set("a", 100)
  expect_identical(cl$get("a"), 100)
  expect_error(cl$get("nope"), "^Missing key$")

  # And it is evaluated once per get(), not once per layer searched.
  n <- 0
  cl <- cache_layered(
    cache_mem(), cache_mem(), cache_mem(),
    missing = {
      n <<- n + 1
      key_missing()
    }
  )
  invisible(cl$get("nope"))
  expect_identical(n, 1)
})


test_that("cache_layered: NULL is a valid cached value", {
  m1 <- cache_mem()
  m2 <- cache_mem()
  cl <- cache_layered(m1, m2)

  m2$set("a", NULL)
  # A stored NULL is a hit, not a miss.
  expect_null(cl$get("a"))
  expect_true(m1$exists("a"))
  expect_null(m1$get("a"))

  # And a NULL set through the layered cache round-trips.
  cl$set("b", NULL)
  expect_null(cl$get("b"))
  expect_true(cl$exists("b"))
})


test_that("cache_layered: keys() always returns a character vector", {
  expect_identical(cache_layered()$keys(), character(0))
  expect_identical(cache_layered(cache_mem())$keys(), character(0))
  expect_identical(cache_layered(cache_mem(), cache_mem())$keys(), character(0))

  m1 <- cache_mem()
  m2 <- cache_mem()
  m1$set("a", 1)
  m2$set("a", 1)
  m2$set("b", 2)
  # Keys present in more than one layer are reported once.
  expect_setequal(cache_layered(m1, m2)$keys(), c("a", "b"))
  expect_length(cache_layered(m1, m2)$keys(), 2)
})


test_that("cache_layered: get_caches() returns the constituent caches", {
  m1 <- cache_mem()
  m2 <- cache_mem()
  cl <- cache_layered(m1, m2)
  expect_identical(cl$get_caches(), list(m1, m2))
})
