// Read-only MSI guard. Runs from the Binary table before InstallFiles.
using System;
using System.IO;
using System.Security.AccessControl;
using System.Security.Principal;
using Microsoft.Win32;

internal static class InstallPathGuard
{
    private const string SystemSid = "S-1-5-18";
    private const string AdministratorsSid = "S-1-5-32-544";
    private const string TrustedInstallerSid =
        "S-1-5-80-956008885-3418522649-1831038044-1853292631-2271478464";
    private const int ReplaceRights = 0x00010000 | 0x00040000 | 0x00080000 |
                                      0x00000040 | 0x10000000;
    private const int CreateRights = 0x00000002 | 0x00000004 | 0x40000000;

    private static bool Trusted(string sid)
    {
        return sid == SystemSid || sid == AdministratorsSid ||
               sid == TrustedInstallerSid;
    }

    private static void CheckAcl(string directory, bool insideProgramFiles)
    {
        DirectorySecurity security = new DirectoryInfo(directory).GetAccessControl(
            AccessControlSections.Owner | AccessControlSections.Access);
        RawSecurityDescriptor raw = new RawSecurityDescriptor(
            security.GetSecurityDescriptorBinaryForm(), 0);
        if (raw.Owner == null || !Trusted(raw.Owner.Value) ||
            raw.DiscretionaryAcl == null)
            throw new InvalidOperationException("Unsafe installation owner or ACL");
        int dangerous = ReplaceRights | (insideProgramFiles ? CreateRights : 0);
        foreach (GenericAce ace in raw.DiscretionaryAcl)
        {
            if ((ace.AceFlags & AceFlags.InheritOnly) != 0)
                continue;
            QualifiedAce rule = ace as QualifiedAce;
            if (rule == null || rule.IsCallback)
                throw new InvalidOperationException("Unsupported installation ACL rule");
            if (rule.AceQualifier == AceQualifier.AccessDenied)
                continue;
            if (rule.AceQualifier != AceQualifier.AccessAllowed ||
                rule.SecurityIdentifier == null)
                throw new InvalidOperationException("Unsupported installation ACL rule");
            if (!Trusted(rule.SecurityIdentifier.Value) &&
                (rule.AccessMask & dangerous) != 0)
                throw new InvalidOperationException("Writable installation parent");
        }
    }

    private static void CheckPath(string executablePath)
    {
        if (!Path.IsPathRooted(executablePath))
            throw new InvalidOperationException("Installation path is not absolute");
        foreach (string part in executablePath.Split(new[] { '\\', '/' }))
            if (part == "..")
                throw new InvalidOperationException("Installation path traverses its parent");

        string programFiles;
        using (RegistryKey localMachine = RegistryKey.OpenBaseKey(
            RegistryHive.LocalMachine, RegistryView.Registry64))
        using (RegistryKey key = localMachine.OpenSubKey(
            @"SOFTWARE\Microsoft\Windows\CurrentVersion"))
        {
            if (key == null)
                throw new InvalidOperationException("Program Files path is unavailable");
            programFiles = key.GetValue("ProgramFilesDir") as string;
        }
        if (String.IsNullOrEmpty(programFiles) || !Path.IsPathRooted(programFiles))
            throw new InvalidOperationException("Program Files path is unavailable");

        string basePath = Path.GetFullPath(programFiles).TrimEnd('\\');
        string selected = Path.GetFullPath(Path.GetDirectoryName(executablePath))
            .TrimEnd('\\');
        if (!selected.StartsWith(basePath + "\\", StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException("Installation must be inside Program Files");
        // Only the final folder may be new. A newly created intermediate folder
        // could inherit an inherit-only DeleteChild ACE from its parent.
        if (!Directory.Exists(Path.GetDirectoryName(selected)))
            throw new InvalidOperationException("Installation parent must already exist");

        string current = selected;
        while (true)
        {
            bool inside = current.StartsWith(basePath + "\\",
                StringComparison.OrdinalIgnoreCase) ||
                String.Equals(current, basePath, StringComparison.OrdinalIgnoreCase);
            try
            {
                FileAttributes attributes = File.GetAttributes(current);
                if ((attributes & FileAttributes.Directory) == 0 ||
                    (attributes & FileAttributes.ReparsePoint) != 0)
                    throw new InvalidOperationException("Installation path is not a real directory");
                CheckAcl(current, inside);
            }
            catch (FileNotFoundException) { }
            catch (DirectoryNotFoundException) { }
            string parent = Path.GetDirectoryName(current);
            if (String.IsNullOrEmpty(parent) ||
                String.Equals(parent, current, StringComparison.OrdinalIgnoreCase))
                break;
            current = parent;
        }
        // A pre-existing file can carry its own writable ACE and survive MSI
        // file versioning. Only a new or empty selected leaf is safe to reuse.
        if (Directory.Exists(selected))
            foreach (string entry in Directory.EnumerateFileSystemEntries(selected))
                throw new InvalidOperationException("Installation folder is not empty");
    }

    private static int Main(string[] args)
    {
        try
        {
            if (args.Length != 1)
                throw new InvalidOperationException("Missing installation path");
            CheckPath(args[0]);
            return 0;
        }
        catch (Exception)
        {
            Console.Error.WriteLine(
                "Choose a protected folder inside Program Files and retry installation.");
            return 1;
        }
    }
}
