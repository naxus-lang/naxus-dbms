// Delete policy. The WAL owner enforces the hard recovery limits.
static int defer_delete(U staged, U folded, U logged) {
    return staged < 96*CHUNK && logged < 32*CHUNK &&
           staged + folded < 192*CHUNK;
}
