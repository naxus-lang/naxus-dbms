// Delete requests contain keys and empty values. Keep their append policy
// local to this slice even though the on-disk record layout is shared.
static U append_delete(int fd, U offset, const unsigned char *header) {
    memcpy(wire-RECORD,header,RECORD);
    return write_at(fd,wire-RECORD,RECORD+length,offset);
}
