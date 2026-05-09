
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/*
 * To change this license header, choose License Headers in Project Properties.
 * To change this template file, choose Tools | Templates
 * and open the template in the editor.
 */

/**
 *
 * @author sonikagautami
 * @date May 3, 2017
 */
public class Test {
    
    public static void main(String[] args) {
        new Test("http://192.168.105.109:8080/job/MRX_Talend_Build/20/console");
    }

    public Test(String url) {
        
        Pattern p = Pattern.compile("^(\\S+:)?//(.*@)?([^/:]+)");
        Matcher m = p.matcher(url);
        
        String fullDomain = "";
        if(m.find()){
            fullDomain = m.group(3);
        }
        System.out.println( fullDomain );
        
        
        
    }
    

}
