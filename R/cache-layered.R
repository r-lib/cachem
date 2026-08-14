#' Compose any number of cache objects into a new, layered cache object
#'
#' Note that `cache_layered` is currently experimental.
#'
#' @section Missing keys:
#'
#'   When `get()` is called, each underlying cache is searched in turn, from
#'   the first to the last.
#'
#'   Underlying caches are always called with key_missing() to ensure a cache
#'   miss can be reliably diagnosed and the search propagates through all
#'   layers.
#'
#'   If the key is not present in any of the layers, then the layered cache's
#'   own `missing` expression is evaluated and its value is returned.
#'
#' @param ... Cache objects to compose into a new, layered cache object.
#' @inheritParams cache_disk
#'
#' @return A layered caching object, with class `cache_layered`.
#' @examples
#'
#' # Make a layered cache from a small memory cache and large disk cache
#' m <- cache_mem(max_size = 100 * 1024^2)
#' d <- cache_disk(max_size = 2 * 1024^3)
#' cl <- cache_layered(m, d)
#' @export
cache_layered <- function(..., missing = key_missing(), logfile = NULL) {
  caches <- list(...)
  missing_ <- enquo(missing)
  logfile_ <- logfile

  # ============================================================================
  # Logging
  # ============================================================================
  # This needs to be defined first, because it's used in initialization.
  log_ <- function(text) {
    if (is.null(logfile_)) return()

    text <- paste0(format(Sys.time(), "[%Y-%m-%d %H:%M:%OS3] cache_layered "), text)
    cat(text, sep = "\n", file = logfile_, append = TRUE)
  }

  get <- function(key, missing = missing_) {
    log_(paste0("Get: ", key))

    # Search down the caches for the object
    for (i in seq_along(caches)) {
      # Always ask for a key_missing() sentinel, rather than relying on the
      # constituent cache's own `missing` value. If a cache was created with,
      # say, `missing = NULL`, then a miss would be indistinguishable from a
      # hit on a NULL value and the search would stop here.
      value <- caches[[i]]$get(key, missing = key_missing())

      if (!is.key_missing(value)) {
        log_(paste0("Get from ", class(caches[[i]])[1], "... hit"))
        # Set the value in any caches where we searched and missed.
        for (j in seq_len(i-1)) {
          caches[[j]]$set(key, value)
        }
        return(value)
      } else {
        log_(paste0("Get from ", class(caches[[i]])[1], "... miss"))
      }
    }

    # The key was not present in any layer. This is also the path taken when
    # there are no layers at all.
    missing <- as_quosure(missing)
    eval_tidy(missing)
  }

  set <- function(key, value) {
    for (cache in caches) {
      cache$set(key, value)
    }
    invisible(TRUE)
  }

  exists <- function(key) {
    for (cache in caches) {
      if (cache$exists(key)) {
        return(TRUE)
      }
    }
    FALSE
  }

  keys <- function() {
    # as.character() is needed because unlist() returns NULL, not character(0),
    # when there are no caches.
    as.character(unique(unlist(
      lapply(caches, function (cache) {
        cache$keys()
      }),
      use.names = FALSE
    )))
  }

  remove <- function(key) {
    for (cache in caches) {
      cache$remove(key)
    }
    invisible(TRUE)
  }

  reset <- function() {
    for (cache in caches) {
      cache$reset()
    }
    invisible(TRUE)
  }

  get_caches <- function() {
    caches
  }

  structure(
    list(
      get = get,
      set = set,
      exists = exists,
      keys = keys,
      remove = remove,
      reset = reset,
      get_caches = get_caches
    ),
    class = c("cache_layered", "cachem")
  )
}

