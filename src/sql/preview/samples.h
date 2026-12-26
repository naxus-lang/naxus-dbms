// Bound examples independently of totals. A sample always contains a whole
// row, schema object or multiplicity change, never part of one.
typedef struct {
    Json *items;
    size_t count,bytes;
} Samples;

static size_t wire_bytes(Json *v) {
    return strlen(json_object_to_json_string_ext(v,JSON_C_TO_STRING_PLAIN));
}
static Samples samples(size_t bytes) {
    return (Samples){json_object_new_array(),0,bytes};
}
static void remember_sample(Samples *s,Json *v) {
    ++s->count;
    size_t n=s->bytes ? wire_bytes(v)+1 : 1;
    if (n<=s->bytes) {
        s->bytes-=n;
        add(s->items,v);
    } else json_object_put(v);
}
static Json *sample_summary(Samples s) {
    Json *out=json_object_new_object();
    ident(out,"count",s.count);
    ident(out,"omitted",s.count-json_object_array_length(s.items));
    put(out,"items",s.items);
    return out;
}
