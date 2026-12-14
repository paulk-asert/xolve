/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// A plain C consumer of the Arrow C Data and C Stream interfaces, as a native engine (DataFusion,
// DuckDB, Velox) would be: it knows nothing about Java. Xolve's structs reach it through FFM; its
// calls to release(), get_next() ... go back into Java through FFM upcall stubs.
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#define ARROW_FLAG_NULLABLE 2

struct ArrowSchema {
  const char* format;
  const char* name;
  const char* metadata;
  int64_t flags;
  int64_t n_children;
  struct ArrowSchema** children;
  struct ArrowSchema* dictionary;
  void (*release)(struct ArrowSchema*);
  void* private_data;
};

struct ArrowArray {
  int64_t length;
  int64_t null_count;
  int64_t offset;
  int64_t n_buffers;
  int64_t n_children;
  const void** buffers;
  struct ArrowArray** children;
  struct ArrowArray* dictionary;
  void (*release)(struct ArrowArray*);
  void* private_data;
};

struct ArrowArrayStream {
  int (*get_schema)(struct ArrowArrayStream*, struct ArrowSchema* out);
  int (*get_next)(struct ArrowArrayStream*, struct ArrowArray* out);
  const char* (*get_last_error)(struct ArrowArrayStream*);
  void (*release)(struct ArrowArrayStream*);
  void* private_data;
};

static int valid(const struct ArrowArray* a, int64_t i) {
  const uint8_t* bits = (const uint8_t*) a->buffers[0];
  int64_t j = a->offset + i;
  return bits == NULL || ((bits[j >> 3] >> (j & 7)) & 1);
}

// adds column c of a struct array (a record batch) to sums[c] / nonnull[c]; strings add their lengths
static void add_column(const char* format, const struct ArrowArray* a, double* sum, int64_t* nonnull) {
  for (int64_t i = 0; i < a->length; i++) {
    if (!valid(a, i)) continue;
    int64_t j = a->offset + i;
    double v = 0;
    switch (format[0]) {
      case 'f': v = ((const float*) a->buffers[1])[j]; break;
      case 'g': v = ((const double*) a->buffers[1])[j]; break;
      case 'i': v = ((const int32_t*) a->buffers[1])[j]; break;
      case 'l': v = (double) ((const int64_t*) a->buffers[1])[j]; break;
      case 'b': v = (((const uint8_t*) a->buffers[1])[j >> 3] >> (j & 7)) & 1; break;
      case 'u': { const int32_t* off = (const int32_t*) a->buffers[1]; v = off[j + 1] - off[j]; break; }
    }
    *sum += v;
    (*nonnull)++;
  }
}

static void add_batch(const struct ArrowSchema* s, const struct ArrowArray* a, double* sums, int64_t* nonnull,
                      int64_t max_cols, int64_t* rows) {
  for (int64_t c = 0; c < a->n_children && c < max_cols; c++) {
    add_column(s->children[c]->format, a->children[c], &sums[c], &nonnull[c]);
  }
  *rows += a->length;
}

// One record batch: reads it, then releases schema and array. Returns its row count.
int64_t xolve_consume_batch(struct ArrowSchema* schema, struct ArrowArray* array, double* sums, int64_t* nonnull,
                            int64_t max_cols) {
  int64_t rows = 0;
  if (strcmp(schema->format, "+s") != 0) return -1;
  add_batch(schema, array, sums, nonnull, max_cols, &rows);
  array->release(array);
  schema->release(schema);
  return (array->release == NULL && schema->release == NULL) ? rows : -2;
}

// A whole stream. keep_all: hold every batch until the end (as engines that collect their input do),
// else release each before asking for the next. Returns the number of batches, or -errno.
int64_t xolve_consume_stream(struct ArrowArrayStream* stream, double* sums, int64_t* nonnull, int64_t max_cols,
                             int64_t* rows, int keep_all, char* error, int64_t error_size) {
  struct ArrowSchema schema;
  int rc = stream->get_schema(stream, &schema);
  if (rc != 0) return -rc;
  int64_t batches = 0, capacity = 16;
  struct ArrowArray* kept = keep_all ? malloc(sizeof(struct ArrowArray) * capacity) : NULL;
  for (;;) {
    struct ArrowArray array;
    rc = stream->get_next(stream, &array);
    if (rc != 0) {
      const char* msg = stream->get_last_error(stream);
      if (msg != NULL && error != NULL) { strncpy(error, msg, error_size - 1); error[error_size - 1] = 0; }
      break;
    }
    if (array.release == NULL) break;          // end of stream
    add_batch(&schema, &array, sums, nonnull, max_cols, rows);
    batches++;
    if (keep_all) {
      if (batches > capacity) { capacity *= 2; kept = realloc(kept, sizeof(struct ArrowArray) * capacity); }
      kept[batches - 1] = array;               // moved: the struct is ours, its buffers still the producer's
    } else {
      array.release(&array);
    }
  }
  if (keep_all) {
    for (int64_t b = 0; b < batches; b++) kept[b].release(&kept[b]);
    free(kept);
  }
  schema.release(&schema);
  stream->release(stream);
  return rc != 0 ? -rc : batches;
}
