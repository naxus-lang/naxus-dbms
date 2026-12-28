// On the tested macOS json-c 0.19 build, putting a populated container
// leaves allocations behind even for {"a":1}. Empty our bounded SQL reply
// containers at the last-reference callback. Referenced children (plans,
// columns, examples) stay live until their own last owner releases them.
// Only this translation unit constructs these objects. No parsed or caller-
// owned JSON, custom serializers, or unbounded document nesting is involved.
static void empty_reply(struct json_object *v,void *unused) {
    (void)unused;
    if (json_object_is_type(v,json_type_array)) {
        size_t n=json_object_array_length(v);
        if (n) json_object_array_del_idx(v,0,n);
    } else {
        json_object_object_foreach(v,name,child) {
            (void)child;
            json_object_object_del(v,name);
        }
    }
}

static struct json_object *reply_container(struct json_object *v) {
    if (v) json_object_set_userdata(v,NULL,empty_reply);
    return v;
}
#define json_object_new_object() reply_container(json_object_new_object())
#define json_object_new_array() reply_container(json_object_new_array())
