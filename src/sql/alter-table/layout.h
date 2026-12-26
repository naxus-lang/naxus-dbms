// Keep decoding the old layout until every replacement has been staged.
uint64_t sql_default(uint64_t i) {
    if (want_details && statement==INSERT_K) assignments[i]=1;
    return fields[i].default_value;
}
void sql_set_default(uint64_t i, uint64_t x) { fields[i].default_value=x; }
void sql_rename_field(uint64_t i, uint64_t name) { fields[i].name=name; }
uint64_t sql_rename_table(uint64_t name) {
    int err=save_name(table_name,8);
    if (!err) err=save_name(name,6);
    table_name=name;
    return err;
}
uint64_t sql_unused(uint64_t name) {
    unsigned char k[64]={0x11};
    size_t n=strlen(names[name]);
    memcpy(k+1,names[name],n);
    int err=lookup(k,n+1,NO_TABLE);
    return err==NO_TABLE ? 0 : err ? err : EXISTS;
}
uint64_t sql_required_field(uint64_t i,uint64_t flag) {
    Field *f=fields+i;
    if (flag==f->flags) return 0;
    if (flag && last_constraint==UINT32_MAX) return LIMIT;
    f->flags=flag;
    f->constraint_id=flag ? ++last_constraint : 0;
    return save_meta();
}
uint64_t sql_save_table(void) { return save_schema(7); }
uint64_t sql_drop_table(void) {
    --live;
    int err=save_meta();
    if (!err) err=save_name(table_name,8);
    return err ? err : save_schema(8);
}
static Field old_fields[128];
static unsigned old_count,old_primary;
static Word old_layout;

uint64_t sql_layout(uint64_t at, uint64_t name, uint64_t flags, uint64_t x) {
    if (layout==UINT32_MAX || (name && last_column==UINT32_MAX)) return LIMIT;
    if (name && flags && last_constraint==UINT32_MAX) return LIMIT;
    memcpy(old_fields,fields,sizeof fields);
    old_count=field_count;
    old_primary=primary;
    old_layout=layout++;
    if (want_details) rewrite_column=name ? last_column+1 : fields[at].id;
    if (name) {
        fields[field_count++]=(Field){.id=++last_column,.name=name,.flags=flags,
            .constraint_id=flags ? ++last_constraint : 0,.default_value=x,
            .null=x>=SQL_NULL,.biased=x};
        if (flags) return save_meta();
    } else {
        --field_count;
        memmove(fields+at,fields+at+1,(field_count-at)*sizeof(Field));
        if (at<primary) --primary;
    }
    return 0;
}
uint64_t sql_convert_row(void) {
    Field current[128];
    memcpy(current,fields,sizeof fields);
    unsigned count=field_count,pk=primary;
    memcpy(fields,old_fields,sizeof fields);
    field_count=old_count;
    primary=old_primary;
    layout=old_layout;
    int status=sql_row();
    if (status==1) {
        for (unsigned i=0,j=0;i<count;++i) {
            while (j<old_count && fields[j].id<current[i].id) ++j;
            if (j<old_count && fields[j].id==current[i].id) {
                current[i].biased=fields[j].biased;
                current[i].null=fields[j].null;
            }
        }
    }
    memcpy(fields,current,sizeof fields);
    field_count=count;
    primary=pk;
    layout=old_layout+1;
    return status;
}
