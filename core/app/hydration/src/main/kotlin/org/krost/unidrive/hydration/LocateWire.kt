package org.krost.unidrive.hydration

import org.krost.unidrive.ipc.LocateItem

// One hydration.locate item on the wire.
internal fun Located.toWire(): LocateItem =
    when (val f = found) {
        is LocatedItem.Listed -> LocateItem.Listed(remoteId = remoteId, path = f.path, isFolder = f.isFolder)
        is LocatedItem.Trashed -> LocateItem.Trashed(remoteId = remoteId, isFolder = f.isFolder)
        LocatedItem.Unknown -> LocateItem.Unknown(remoteId = remoteId)
    }
