// A flat list of query blocks keeps the JSON depth independent of the
// expression depth. Each block lists sources in logical left-to-right order.
void sql_plan(uint64_t q,uint64_t purpose,uint64_t join,uint64_t keys,uint64_t aggregates,uint64_t flags) {
    if (!plan) {
        plan=json_object_new_object();
        put(plan,"queries",json_object_new_array());
    }
    Json *block=json_object_new_object();
    ident(block,"id",q);
    put(block,"kind",str(!purpose ? "SELECT" : purpose==17 ? "IN" : "EXISTS"));
    put(block,"sources",json_object_new_array());
    if (join) put(block,"join",str(join==2 ? "LEFT" : "INNER"));
    put(block,"filter",json_object_new_boolean(flags&1));
    put(block,"having",json_object_new_boolean(flags&2));
    ident(block,"groupKeys",keys);
    ident(block,"aggregates",aggregates);
    add(get(plan,"queries"),block);
}
void sql_plan_source(uint64_t s,uint64_t code,uint64_t pos,uint64_t outer) {
    Source *r=sources[s];
    int64_t path=(int64_t)code;
    Json *block=item(get(plan,"queries"),s/2);
    Json *scan=json_object_new_object();
    ident(scan,"tableId",r->id);
    put(scan,"alias",str(names[r->alias]));
    put(scan,"node",str(path==-1 ? "TableScan" : path==-2 ? "PrimaryKeyLookup" : "IndexLookup"));
    if (path!=-1) {
        ident(scan,"columnId",r->def[pos].id);
        if (path>=0) ident(scan,"indexId",objects[path].idx);
        if (s%2) ident(scan,"outerColumnId",sources[s-1]->def[outer].id);
    }
    add(get(block,"sources"),scan);
}
void sql_multi_source(void) { used_index=0; }
