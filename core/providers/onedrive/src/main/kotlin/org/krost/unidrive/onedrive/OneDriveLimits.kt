package org.krost.unidrive.onedrive

/**
 * The largest file OneDrive (personal and business) and SharePoint take: 250 GB ("Restrictions and limitations in OneDrive
 * and SharePoint", https://support.microsoft.com/office/restrictions-and-limitations-in-onedrive-and-sharepoint-64883a5d-228e-48f5-b3d2-eb39e07630fa).
 * Taken as decimal gigabytes, the lower reading, so no file the service refuses passes the preflight.
 */
internal const val ONEDRIVE_MAX_FILE_SIZE_BYTES: Long = 250L * 1000 * 1000 * 1000
