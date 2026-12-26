// Render missing values separately from SQL NULL. All untrusted names and
// values are JSON escaped, even for a terminal.
static const char *shown(Json *v,const char *field) {
    Json *value;
    if (!json_object_object_get_ex(v,field,&value)) return "<absent>";
    return value ? json_object_to_json_string_ext(value,JSON_C_TO_STRING_PLAIN) : "NULL";
}
static void show_details(Json *d) {
    Json *s=get(d,"schema"),*rows=get(d,"rows");
    printf("SCHEMA  %s changes (%s omitted)\n",shown(s,"count"),shown(s,"omitted"));
    Json *a=get(s,"items");
    for (size_t i=0;i<json_object_array_length(a);++i) {
        Json *v=item(a,i);
        printf("  table #%s  %s #%s  %s -> %s\n",shown(v,"tableId"),string_field(v,"kind"),
               shown(v,"id"),shown(v,"before"),shown(v,"after"));
    }
    printf("DATA  %s rows (%s omitted), %s changed cells\n",
           shown(rows,"count"),shown(rows,"omitted"),shown(d,"changedCells"));
    a=get(rows,"items");
    for (size_t i=0;i<json_object_array_length(a);++i) {
        Json *v=item(a,i),*cols=get(v,"columns");
        printf("  %s #%s  primary key %s  %s\n",
               shown(v,get(v,"afterTable") ? "afterTable" : "beforeTable"),
               shown(v,"tableId"),shown(v,"primaryKey"),string_field(v,"change"));
        for (size_t j=0;j<json_object_array_length(cols);++j) {
            Json *c=item(cols,j);
            printf("    column #%s  ",shown(c,"columnId"));
            if (get(c,"beforeName")) printf("%s ",shown(c,"beforeName"));
            printf("%s -> ",shown(c,"before"));
            if (get(c,"afterName")) printf("%s ",shown(c,"afterName"));
            printf("%s  (%s, statement %s)\n",shown(c,"after"),shown(c,"source"),shown(c,"statement"));
        }
    }
}
static void show_comparisons(Json *a) {
    for (size_t i=0;i<json_object_array_length(a);++i) {
        Json *r=item(a,i),*s=get(r,"changes");
        printf("COMPARE %zu  %s\n",i+1,string_field(r,"status"));
        for (int j=0;j<2;++j) {
            const char *phase=j ? "after" : "before";
            Json *v=get(r,phase);
            if (get(v,"error")) printf("  %s  %s\n",phase,shown(v,"error"));
            else {
                printf("  %s  %s rows  %s\n",phase,shown(v,"rowCount"),shown(v,"columns"));
                if (!j || !flag_is(r,"planChanged",0)) printf("    plan  %s\n",shown(v,"plan"));
            }
        }
        if (get(r,"planChanged"))
            printf("  plan %s\n",flag_is(r,"planChanged",1) ? "changed" : "unchanged");
        Json *changes=get(r,"planChanges");
        if (changes) for (size_t j=0;j<json_object_array_length(changes);++j) {
            Json *v=item(changes,j);
            printf("    query %s",shown(v,"queryId"));
            if (get(v,"source")) printf(" source %s",shown(v,"source"));
            printf("  %s  %s -> %s\n",shown(v,"field"),shown(v,"before"),shown(v,"after"));
        }
        if (!s) continue;
        printf("  added %s  removed %s  (%s distinct changes omitted)\n",
               shown(r,"addedRows"),shown(r,"removedRows"),shown(s,"omitted"));
        Json *values=get(s,"items");
        for (size_t j=0;j<json_object_array_length(values);++j) {
            Json *v=item(values,j);
            printf("    %s  %s -> %s\n",shown(v,"row"),shown(v,"before"),shown(v,"after"));
        }
    }
}
