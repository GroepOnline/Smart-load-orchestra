package runtime

import "os"

// Claim only the same directory and marker observed before opening/flocking.
func openOrphanWorkspaceRoot(workspace string) (*os.Root, os.FileInfo, bool) {
	preDirInfo, err := os.Lstat(workspace)
	if err != nil || preDirInfo.Mode()&os.ModeSymlink != 0 || !preDirInfo.IsDir() {
		return nil, nil, false
	}
	root, err := os.OpenRoot(workspace)
	if err != nil {
		return nil, nil, false
	}
	rootDirInfo, err := root.Stat(".")
	if err != nil || !rootDirInfo.IsDir() || !os.SameFile(preDirInfo, rootDirInfo) {
		_ = root.Close()
		return nil, nil, false
	}
	return root, rootDirInfo, true
}

func verifyLockedOrphanWorkspace(workspace string, root *os.Root, rootDirInfo, lockFileInfo os.FileInfo) bool {
	postDirInfo, err := os.Lstat(workspace)
	if err != nil || postDirInfo.Mode()&os.ModeSymlink != 0 || !postDirInfo.IsDir() || !os.SameFile(rootDirInfo, postDirInfo) {
		return false
	}
	postLockInfo, err := root.Lstat(workspaceLockFileName)
	if err != nil || !postLockInfo.Mode().IsRegular() || !os.SameFile(lockFileInfo, postLockInfo) {
		return false
	}
	return true
}
