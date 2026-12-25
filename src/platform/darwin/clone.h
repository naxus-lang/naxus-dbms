static int clone_nodes(void) {
    if (fclonefileat(store,dir,nodes,0)) return -1;
    new_nodes = 1;
    return open(nodes, O_RDWR|O_NOFOLLOW|O_CLOEXEC);
}
